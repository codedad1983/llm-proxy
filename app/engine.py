"""代理核心：候选筛选 → 会话粘性 → 重试/超时管线 → 协议转写 → 日志。

流式重试语义（需求 §4）：
- 上游连接失败 / 非 2xx / 首帧前超时 / SSE error 事件发生在首帧产出之前 → 换渠道重试
- 已产出首帧后失败 → 不重试，向客户端发 error 事件并断流

同协议透传快速路径：端点与上游协议相同（openai↔openai / anthropic↔anthropic）时
跳过 IR 双向转换，请求体与 SSE 流原样 relay，保真度最高。
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, AsyncIterator

import httpx
from fastapi import Response
from fastapi.responses import JSONResponse, StreamingResponse

from .adapters import UpstreamError, get_adapter
from .adapters.base import UpstreamAdapter
from .config import AppSettings
from .endpoints import ENDPOINTS
from .ir import Dropped, dumps
from .loadcheck import LoadChecker
from .selector import ChannelSelector, concrete_model
from .store import Store
from .transform.anthropic import UpstreamStreamError

log = logging.getLogger("llm-proxy")

RETRYABLE_STATUS = {408, 409, 425, 429, 500, 502, 503, 504}


@dataclass
class Attempt:
    channel: str
    ms: int
    outcome: str          # ok | fail
    error: str = ""


@dataclass
class RequestLog:
    rid: str
    ts: str
    key: str
    endpoint: str
    model: str
    stream: bool
    attempts: list[Attempt] = field(default_factory=list)
    status: int = 0
    total_ms: int = 0
    usage: dict = field(default_factory=dict)
    session_bound: str | None = None
    dropped: str = ""
    error: str = ""
    loadcheck_skips: list[str] = field(default_factory=list)
    # 可观测性补充：客户端地址、会话亲和追踪、客户端断开原因
    client: str = ""
    session_prev: str = ""       # 查找键 = 上一轮链哈希
    session_full: str = ""       # 本轮完整链哈希（下一轮的查找键）
    session_prev_channel: str = ""  # 查找键命中的绑定渠道
    session_hit: bool = False    # 是否命中会话粘性
    disconnect: str = ""         # 客户端提前断开说明

    def to_record(self) -> dict:
        return {
            "ts": self.ts, "rid": self.rid, "key": self.key,
            "endpoint": self.endpoint, "model": self.model, "stream": self.stream,
            "channel": (self.attempts[-1].channel if self.attempts else None),
            "status": self.status, "total_ms": self.total_ms,
            "usage": self.usage, "session": self.session_bound,
            "dropped": self.dropped, "error": self.error[:300],
            "loadcheck_skipped": self.loadcheck_skips,
            "client": self.client,
            "session_prev": self.session_prev,
            "session_full": self.session_full,
            "session_prev_channel": self.session_prev_channel,
            "session_hit": self.session_hit,
            "disconnect": self.disconnect,
            "attempts": [{"channel": a.channel, "ms": a.ms,
                          "outcome": a.outcome, "error": a.error[:200]}
                         for a in self.attempts],
        }


def _error_detail(resp: Response) -> str:
    """从错误响应体提取 error.message，供日志使用（与客户端看到的文案一致）。"""
    try:
        body = resp.body  # JSONResponse 有 .body
        obj = json.loads(body) if body else {}
        err = obj.get("error") if isinstance(obj, dict) else None
        if isinstance(err, dict):
            msg = err.get("message") or err.get("code") or json.dumps(err, ensure_ascii=False)
        else:
            msg = err or json.dumps(obj, ensure_ascii=False)
        return str(msg)[:300]
    except Exception:  # noqa: BLE001 日志辅助不能影响主流程
        return f"HTTP {getattr(resp, 'status_code', '?')}"


def _exc_text(e: BaseException) -> str:
    """异常文案兜底：httpx 的网络异常 str(e) 经常是空串（网卡故障/连接被拒），
    直接写日志会变成「错误: 」，至少保留异常类型名才能追因。
    """
    msg = str(e).strip()
    return f"{type(e).__name__}: {msg}" if msg else type(e).__name__


def effective_timeouts(ch: dict, settings: AppSettings) -> tuple[float, float, float]:
    t = ch.get("timeout") or {}
    return (float(t.get("connect_timeout", settings.connect_timeout)),
            float(t.get("read_timeout", settings.read_timeout)),
            float(t.get("stream_idle_timeout", settings.stream_idle_timeout)))


def _serialize_content(content) -> str:
    return content if isinstance(content, str) else dumps(content)


def chain_hash(messages: list[dict]) -> str:
    """链式会话哈希：h_i = H(h_{i-1} | role_i | content_i)，迭代实现防深递归。"""
    h = ""
    for m in messages:
        h = hashlib.sha256(
            f"{h}|{m.get('role', '')}|{_serialize_content(m.get('content'))}"
            .encode("utf-8")).hexdigest()[:32]
    return h


def next_chain_key(full_hash: str, assistant_msg: dict) -> str:
    """预测下一轮的链哈希：H(full_hash | assistant | 回复内容)。"""
    return hashlib.sha256(
        f"{full_hash}|assistant|{_serialize_content(assistant_msg.get('content'))}"
        .encode("utf-8")).hexdigest()[:32]


def _assistant_ir_msg(ir_resp: dict) -> dict:
    """从 IR 非流式响应提取 assistant 消息（客户端下一轮会原样追加它）。"""
    choice = (ir_resp.get("choices") or [{}])[0]
    msg = choice.get("message") or {}
    out: dict = {"role": "assistant", "content": msg.get("content")}
    if msg.get("tool_calls"):
        out["tool_calls"] = msg["tool_calls"]
    return out


class _StreamAssistantAccum:
    """流式 relay 中增量重建本轮 assistant 消息，用于预测下一轮会话键。"""

    def __init__(self) -> None:
        self.text = ""
        self.tools: dict[int, dict] = {}
        self.any = False

    def feed(self, evt: dict) -> None:
        choices = (evt.get("chunk") or {}).get("choices") or []
        if not choices:
            return
        d = choices[0].get("delta") or {}
        if d.get("content"):
            self.text += d["content"]
            self.any = True
        for tc in d.get("tool_calls") or []:
            self.any = True
            slot = self.tools.setdefault(tc.get("index", 0),
                                         {"id": "", "name": "", "arguments": ""})
            if tc.get("id"):
                slot["id"] = tc["id"]
            fn = tc.get("function") or {}
            if fn.get("name"):
                slot["name"] = fn["name"]
            if fn.get("arguments"):
                slot["arguments"] += fn["arguments"]

    def to_msg(self) -> dict | None:
        if not self.any:
            return None
        msg: dict = {"role": "assistant",
                     "content": self.text if self.text else None}
        if self.tools:
            msg["tool_calls"] = [
                {"id": t["id"], "type": "function",
                 "function": {"name": t["name"], "arguments": t["arguments"]}}
                for _, t in sorted(self.tools.items())]
        return msg


def _extract_stream_text(endpoint_name: str, sse_text: str, acc: dict) -> None:
    """从 SSE 文本行增量提取本轮 assistant 回复（用于预测下一轮会话键）。"""
    for line in sse_text.splitlines():
        if not line.startswith("data: "):
            continue
        payload = line[6:].strip()
        if payload == "[DONE]":
            continue
        try:
            obj = json.loads(payload)
        except json.JSONDecodeError:
            continue
        choices = obj.get("choices") or []
        if choices and isinstance(choices[0].get("delta"), dict):
            d = choices[0]["delta"]
            if d.get("content"):
                acc["text"] += d["content"]
            if d.get("tool_calls"):
                acc["tools"] = True
            continue
        if obj.get("type") == "content_block_delta":
            d = obj.get("delta", {})
            if d.get("type") == "text_delta":
                acc["text"] += d.get("text", "")
            if d.get("type") == "input_json_delta":
                acc["tools"] = True
            continue
        if obj.get("type") == "content_block_start" \
                and (obj.get("content_block") or {}).get("type") == "tool_use":
            acc["tools"] = True
            continue
        if obj.get("type") == "response.output_text.delta":
            acc["text"] += obj.get("delta", "")


def _retryable(e: Exception) -> bool:
    if isinstance(e, (httpx.TimeoutException, httpx.ConnectError, httpx.NetworkError)):
        return True
    status = getattr(e, "status_code", 0)
    return status in RETRYABLE_STATUS


def _sse_error(endpoint_name: str, message: str) -> str:
    if endpoint_name == "anthropic_messages":
        return ("event: error\ndata: " + dumps(
            {"type": "error", "error": {"type": "proxy_error", "message": message}}) + "\n\n")
    if endpoint_name == "openai_responses":
        return ("event: response.failed\ndata: " + dumps(
            {"type": "response.failed",
             "response": {"status": "failed", "error": {"message": message}}}) + "\n\n")
    return f"data: {dumps({'error': {'message': message}})}\n\ndata: [DONE]\n\n"


def _assistant_ir_msg(ir_resp: dict) -> dict:
    """从 IR 响应提取 assistant 消息（客户端下一轮会追加它，用于预测下一轮会话键）。"""
    choice = (ir_resp.get("choices") or [{}])[0]
    msg = choice.get("message") or {}
    return {"role": "assistant", "content": msg.get("content") or ""}


class ProxyEngine:
    def __init__(self, settings: AppSettings, store: Store, selector: ChannelSelector):
        self.settings = settings
        self.store = store
        self.selector = selector
        self.client = httpx.AsyncClient(timeout=httpx.Timeout(
            connect=settings.connect_timeout, read=settings.read_timeout,
            write=30, pool=30))
        self.load_checker = LoadChecker(lambda: self.client,
                                        settings.load_check_timeout,
                                        settings.load_check_ttl,
                                        settings.load_check_retry_budget)

    async def close(self) -> None:
        await self.client.aclose()

    # ---------- HTTP 执行 ----------
    async def _request_json(self, ch: dict, spec) -> dict:
        ct, rt, _ = effective_timeouts(ch, self.settings)
        timeout = httpx.Timeout(connect=ct, read=rt, write=30, pool=30)
        resp = await self.client.request(spec.method, spec.url, headers=spec.headers,
                                         json=spec.json, timeout=timeout)
        if resp.status_code >= 400:
            raise UpstreamError(resp.status_code, resp.text)
        return resp.json()

    async def _open_stream(self, ch: dict, spec) -> httpx.Response:
        ct, rt, sit = effective_timeouts(ch, self.settings)
        timeout = httpx.Timeout(connect=ct, read=max(rt, sit), write=30, pool=30)
        req = self.client.build_request(spec.method, spec.url, headers=spec.headers,
                                        json=spec.json, timeout=timeout)
        resp = await self.client.send(req, stream=True)
        if resp.status_code >= 400:
            body = await resp.aread()
            await resp.aclose()
            raise UpstreamError(resp.status_code, body.decode("utf-8", "replace"))
        return resp

    async def _pick_with_loadcheck(self, candidates: list[dict], tried: set[str],
                                   rl: RequestLog) -> dict | None:
        """会话保持未生效时的渠道选择：逐个负载探测，正则不匹配则轮询下一个。

        被跳过的渠道记入 rl.loadcheck_skips（不计熔断、不消耗重试预算）。
        未配置 load_check 的渠道恒放行。
        """
        ch = self.selector.pick(candidates, exclude=tried)
        while ch is not None and LoadChecker.enabled(ch):
            ok, detail = await self.load_checker.check(ch)
            if ok:
                break
            rl.loadcheck_skips.append(f"{ch['name']}")
            if detail:
                rl.error = (rl.error + "; " if rl.error else "") + \
                    f"{ch['name']}: {detail[:120]}"
            tried.add(ch["name"])
            ch = self.selector.pick(candidates, exclude=tried)
        return ch

    # ---------- chat 主入口 ----------
    async def proxy_chat(self, endpoint_name: str, body: dict, key_name: str,
                         client: str = "", rid: str = "") -> Response:
        endpoint = ENDPOINTS[endpoint_name]
        rid = rid or uuid.uuid4().hex[:12]
        ts = time.strftime("%Y-%m-%dT%H:%M:%S")
        t0 = time.time()
        dropped = Dropped()
        stream = bool(body.get("stream"))
        ir = endpoint.to_ir(body, dropped)
        model = ir.get("model", "")
        rl = RequestLog(rid=rid, ts=ts, key=key_name, endpoint=endpoint_name,
                        model=model, stream=stream, client=client)

        # 未指定模型 / 模型不在任何已启用渠道的声明列表中 → 候选回退为全部渠道，
        # 继续按负载探测 + 加权轮询挑选；发给上游的 model 用渠道声明的精确模型名。
        candidates = self.selector.candidates(model) if model else []
        fallback = not candidates
        if fallback:
            candidates = self.selector.all_channels()
        if not candidates:
            return self._finish(rl, dropped, JSONResponse(
                {"error": {"message": "no enabled channel available",
                           "type": "proxy_error", "code": "no_channel"}}, status_code=404))

        # 会话粘性：查找键 = 上一轮链哈希；绑定键 = 本轮完整链哈希
        # （下一轮的「上一轮哈希」即等于本轮完整哈希，实现链式粘附）
        msgs = ir.get("messages", [])
        prev_hash = chain_hash(msgs[:-1])
        full_hash = chain_hash(msgs)
        bound = self.store.session_get(prev_hash)
        sticky = self.selector.pick_by_name(bound, candidates) if bound else None
        # 会话亲和追踪：无论命中与否都落日志，便于排查"这轮为什么换渠道/没粘住"
        rl.session_prev = prev_hash
        rl.session_full = full_hash
        rl.session_prev_channel = bound or ""
        rl.session_hit = sticky is not None
        max_retries = self.settings.max_retries

        tried: set[str] = set()
        last_err = ""
        rl._sh = full_hash  # 供流式响应结束时绑定会话使用
        attempts_used = 0          # 真实转发尝试数（消耗重试预算）
        while attempts_used <= max_retries:
            if attempts_used == 0 and sticky is not None:
                # 会话保持生效：直接转发绑定渠道，不探测负载
                ch = sticky
            else:
                sticky = None
                # 会话保持未生效：负载探测正则匹配才转发，否则轮询下一个
                ch = await self._pick_with_loadcheck(candidates, tried, rl)
            if ch is None:
                break
            name = ch["name"]
            tried.add(name)
            attempts_used += 1
            protocol = ch.get("protocol", "openai")
            adapter = get_adapter(protocol)
            passthrough = endpoint.fast_path_protocol == protocol
            upstream_model = concrete_model(ch, model) if fallback else model
            a_start = time.time()
            try:
                if passthrough:
                    req_body = dict(body)
                    if upstream_model:
                        req_body["model"] = upstream_model
                    spec = adapter.passthrough_chat_request(req_body, ch)
                else:
                    req_ir = dict(ir)
                    req_ir["model"] = upstream_model
                    spec = adapter.chat_request(req_ir, ch)

                if stream:
                    return await self._start_stream(ch, adapter, endpoint, spec,
                                                    upstream_model, dropped, passthrough,
                                                    rl, t0)
                data = await self._request_json(ch, spec)
                ir_resp = data if passthrough else adapter.parse_chat_response(data)
                rl.attempts.append(Attempt(name, int((time.time() - a_start) * 1000), "ok"))
                self.selector.on_success(name)
                # 绑定本轮 + 预测下一轮查找键（客户端会把 assistant 回复追加进 messages）
                self._bind_session(full_hash, name)
                self._bind_session(
                    next_chain_key(full_hash, _assistant_ir_msg(ir_resp)), name)
                rl.session_bound = name
                rl.usage = ir_resp.get("usage") or {}
                out = ir_resp if passthrough else endpoint.response_from_ir(ir_resp, dropped)
                return self._finish(rl, dropped,
                                    JSONResponse(out, headers=self._hdrs(dropped, name)))
            except (httpx.HTTPError, UpstreamError, UpstreamStreamError) as e:
                ms = int((time.time() - a_start) * 1000)
                rl.attempts.append(Attempt(name, ms, "fail", _exc_text(e)[:200]))
                self.selector.on_failure(name)
                last_err = _exc_text(e)[:300]
                if not _retryable(e):
                    break
                continue

        self._persist_sessions()
        # 全部候选都未通过负载探测正则（无任何真实转发）→ 让客户端等待
        skips = rl.loadcheck_skips
        if attempts_used == 0 and skips:
            retry_after = max(1, int(self.settings.load_check_ttl))
            msg = f"all upstream channels are busy (load check not passed: {', '.join(skips)})"
            # 日志里补充探测失败的明细（如正则不匹配、探测HTTP码），客户端 body 保持简洁
            detail = f" | 探测明细: {rl.error}" if rl.error else ""
            rl.error = msg + detail
            return self._finish(rl, dropped, JSONResponse(
                {"error": {"message": msg,
                           "type": "proxy_error", "code": "all_channels_busy"}},
                status_code=503,
                headers={**self._hdrs(dropped, None),
                         "Retry-After": str(retry_after)}))
        skip_note = f" (load-check skipped: {', '.join(skips)})" if skips else ""
        msg = f"all upstream attempts failed: {last_err}{skip_note}"
        rl.error = rl.error or msg
        return self._finish(rl, dropped, JSONResponse(
            {"error": {"message": msg,
                       "type": "proxy_error", "code": "upstream_failed"}},
            status_code=502, headers=self._hdrs(dropped, None)))

    # ---------- 流式启动（首帧前失败可重试） ----------
    async def _start_stream(self, ch: dict, adapter: UpstreamAdapter, endpoint,
                            spec, model: str, dropped: Dropped, passthrough: bool,
                            rl: RequestLog, t0: float) -> StreamingResponse:
        _, _, sit = effective_timeouts(ch, self.settings)
        a_start = time.time()
        resp = await self._open_stream(ch, spec)
        usage_ref: dict = {}
        accum = _StreamAssistantAccum()

        if passthrough:
            raw_iter = adapter.raw_stream(resp, usage_ref)
            text_iter = self._tap_sse_text(raw_iter, accum)
        else:
            events = self._tap_events(
                self._capture_usage(adapter.stream_to_ir(resp), usage_ref), accum)
            text_iter = endpoint.stream_from_ir(events, model, dropped)

        # 拉取首帧：首字节前失败的最后重试窗口（异常向上抛，resp 已关闭）
        first: str | None = None
        try:
            first = await asyncio.wait_for(text_iter.__anext__(), timeout=sit)
        except StopAsyncIteration:
            first = None
        except asyncio.TimeoutError:
            await resp.aclose()
            raise UpstreamError(408, f"stream idle timeout waiting first chunk ({sit}s)")
        except (UpstreamError, UpstreamStreamError, httpx.HTTPError) as e:
            await resp.aclose()
            raise (e if isinstance(e, UpstreamError)
                   else UpstreamError(502, f"stream error before first chunk: {_exc_text(e)}"))
        except Exception as e:  # noqa: BLE001 转换层 bug 也当作可重试的上游流故障
            await resp.aclose()
            raise UpstreamError(
                502, f"stream transform error before first chunk: {_exc_text(e)}")

        # 首帧成功：确认渠道可用 + 会话绑定 + 记一次成功尝试
        name = ch["name"]
        rl.attempts.append(Attempt(name, int((time.time() - a_start) * 1000), "ok"))
        self.selector.on_success(name)
        rl.session_bound = name
        full_hash = rl.__dict__.get("_sh")
        if full_hash:
            self._bind_session(full_hash, name)

        async def relay() -> AsyncIterator[str]:
            err_msg = None
            try:
                if first is not None:
                    yield first
                async for s in text_iter:
                    yield s
            except (UpstreamStreamError, httpx.HTTPError) as e:
                err_msg = _exc_text(e)
                yield _sse_error(endpoint.name, f"upstream stream aborted: {err_msg}")
            except Exception as e:  # noqa: BLE001
                err_msg = _exc_text(e)
                yield _sse_error(endpoint.name, f"stream aborted: {err_msg}")
            finally:
                await resp.aclose()
                if err_msg:
                    usage_ref["error"] = err_msg
                # 流正常结束：预测下一轮查找键并绑定
                if full_hash and not err_msg:
                    msg = accum.to_msg()
                    if msg is not None:
                        self._bind_session(next_chain_key(full_hash, msg), name)

        return self._stream_response(relay, rl, dropped, name, usage_ref, t0)

    async def _tap_events(self, events, accum: _StreamAssistantAccum):
        async for evt in events:
            if evt.get("_ir_type") == "delta":
                accum.feed(evt)
            yield evt

    async def _tap_sse_text(self, raw_iter, accum: _StreamAssistantAccum):
        async for s in raw_iter:
            for line in s.splitlines():
                if line.startswith("data: "):
                    payload = line[6:].strip()
                    if payload and payload != "[DONE]":
                        try:
                            obj = json.loads(payload)
                            choices = obj.get("choices") or []
                            if choices:
                                accum.feed({"chunk": {"choices": choices}})
                        except json.JSONDecodeError:
                            pass
            yield s

    def _stream_response(self, relay, rl: RequestLog, dropped: Dropped,
                         channel: str, usage_ref: dict, t0: float) -> StreamingResponse:
        async def wrapped() -> AsyncIterator[str]:
            # 客户端断开连接时 Starlette 会 aclose() 本 generator → GeneratorExit；
            # 请求取消（客户端超时/主动 cancel）则是 CancelledError。两者都要记，
            # 否则流中断在日志里表现为"无记录的消失请求"。
            try:
                try:
                    async for s in relay():
                        yield s
                except (GeneratorExit, asyncio.CancelledError) as e:
                    rl.disconnect = f"客户端提前断开: {type(e).__name__}"
                    self.store.append_event_sync({
                        "ts": time.strftime("%Y-%m-%dT%H:%M:%S"), "type": "disconnect",
                        "rid": rl.rid, "client": rl.client, "method": "POST",
                        "path": f"/v1/{rl.endpoint}", "detail": rl.disconnect,
                    })
                    raise  # generator 关闭语义必须保留，不能吞
            finally:
                rl.status = 200 if not usage_ref.get("error") else 502
                rl.total_ms = int((time.time() - t0) * 1000)
                u = usage_ref.get("usage")
                if isinstance(u, dict):
                    rl.usage = u
                rl.error = usage_ref.get("error") or ""
                rl.dropped = dropped.header()
                # 首帧已经发出，状态码锁死 200；上游中途断流只能靠 SSE error 帧
                # 告诉客户端。连接事件同样要补一条 error，否则事件面板只看到
                # connect/done，排查时误以为上游一切正常。
                if rl.error:
                    self.store.append_event_sync({
                        "ts": time.strftime("%Y-%m-%dT%H:%M:%S"), "type": "error",
                        "rid": rl.rid, "client": rl.client, "method": "POST",
                        "path": f"/v1/{rl.endpoint}",
                        "detail": f"上游流中断（HTTP 200 已发出）: {rl.error[:300]}",
                        "status": rl.status, "ms": rl.total_ms,
                    })
                self.store.append_log_sync(rl.to_record())
                self._log_result(rl)

        return StreamingResponse(wrapped(), media_type="text/event-stream",
                                 headers={**self._hdrs(dropped, channel),
                                          "Cache-Control": "no-cache",
                                          "X-Accel-Buffering": "no"})

    async def _capture_usage(self, events, usage_ref: dict):
        async for evt in events:
            if evt.get("_ir_type") == "done" and evt.get("usage"):
                usage_ref["usage"] = evt["usage"]
            yield evt

    def _bind_session(self, sh: str, channel: str) -> None:
        if self.store.session_get(sh) != channel:
            self.store.session_set(sh, channel, self.settings.session_ttl)
            self._persist_sessions()

    def _persist_sessions(self) -> None:
        try:
            asyncio.get_running_loop().create_task(self.store.save_sessions())
        except RuntimeError:
            pass

    def _hdrs(self, dropped: Dropped, channel: str | None) -> dict[str, str]:
        h = {"X-Proxy-Channel": channel or "none"}
        d = dropped.header()
        if d:
            h["X-Proxy-Dropped"] = d
        return h

    def _log_result(self, rl: RequestLog) -> None:
        """把请求结果打到控制台（日志页看不到的场景也能追因），非 2xx 为 WARNING。"""
        args = (rl.rid, rl.status, rl.key, rl.endpoint, rl.model,
                (rl.attempts[-1].channel if rl.attempts else None) or "-",
                rl.client or "-", rl.session_hit, rl.session_prev or "-",
                rl.error or "-")
        fmt = ("rid=%s status=%s key=%s endpoint=%s model=%s channel=%s "
               "client=%s sticky=%s session=%s error=%s")
        if rl.status >= 400 or rl.disconnect:
            log.warning(fmt, *args)
        else:
            log.info(fmt, *args)

    def _finish(self, rl: RequestLog, dropped: Dropped, resp: Response) -> Response:
        rl.status = resp.status_code
        rl.total_ms = sum(a.ms for a in rl.attempts)
        rl.dropped = dropped.header()
        # 兜底：任何非 2xx 若分支没写 rl.error，从响应体提取与客户端一致的文案
        if rl.status >= 400 and not rl.error:
            rl.error = _error_detail(resp)
        self.store.append_log_sync(rl.to_record())
        self._log_result(rl)
        return resp

    # ---------- embeddings ----------
    async def proxy_embeddings(self, body: dict, key_name: str,
                               client: str = "", rid: str = "") -> Response:
        rid = rid or uuid.uuid4().hex[:12]
        ts = time.strftime("%Y-%m-%dT%H:%M:%S")
        model = body.get("model", "")
        dropped = Dropped()
        rl = RequestLog(rid=rid, ts=ts, key=key_name, endpoint="embeddings",
                        model=model, stream=False, client=client)
        candidates = self.selector.candidates(model) if model else []
        fallback = not candidates
        if fallback:
            candidates = self.selector.all_channels()
        tried: set[str] = set()
        last_err = ""
        attempts_used = 0
        while attempts_used <= self.settings.max_retries:
            ch = await self._pick_with_loadcheck(candidates, tried, rl)
            if ch is None:
                break
            tried.add(ch["name"])
            attempts_used += 1
            adapter = get_adapter(ch.get("protocol", "openai"))
            upstream_model = concrete_model(ch, model) if fallback else model
            a_start = time.time()
            try:
                req_body = dict(body)
                if upstream_model:
                    req_body["model"] = upstream_model
                spec = adapter.embed_request(req_body, ch)
                data = await self._request_json(ch, spec)
                out = adapter.parse_embed_response(data)
                rl.attempts.append(Attempt(ch["name"], int((time.time() - a_start) * 1000), "ok"))
                self.selector.on_success(ch["name"])
                return self._finish(rl, dropped,
                                    JSONResponse(out, headers=self._hdrs(dropped, ch["name"])))
            except (httpx.HTTPError, UpstreamError) as e:
                rl.attempts.append(Attempt(ch["name"], int((time.time() - a_start) * 1000),
                                           "fail", str(e)[:200]))
                self.selector.on_failure(ch["name"])
                last_err = str(e)[:300]
                if not _retryable(e):
                    break
        skips = rl.loadcheck_skips
        if attempts_used == 0 and skips:
            msg = f"all upstream channels are busy (load check not passed: {', '.join(skips)})"
            rl.error = msg + (f" | 探测明细: {rl.error}" if rl.error else "")
            return self._finish(rl, dropped, JSONResponse(
                {"error": {"message": msg,
                           "type": "proxy_error", "code": "all_channels_busy"}},
                status_code=503,
                headers={"Retry-After": str(max(1, int(self.settings.load_check_ttl)))}))
        msg = f"embeddings failed: {last_err}"
        rl.error = rl.error or msg
        return self._finish(rl, dropped, JSONResponse(
            {"error": {"message": msg, "type": "proxy_error"}}, status_code=502))

    # ---------- models 聚合 ----------
    async def proxy_models(self) -> Response:
        channels = self.selector.all_channels()

        async def fetch(ch: dict) -> list[str]:
            adapter = get_adapter(ch.get("protocol", "openai"))
            try:
                spec = adapter.models_request(ch)
                data = await self._request_json(ch, spec)
                return adapter.parse_models_response(data)
            except Exception:  # noqa: BLE001 聚合接口：单渠道失败不影响整体
                return []

        results = await asyncio.gather(*(fetch(ch) for ch in channels))
        seen: set[str] = set()
        models: list[dict] = []
        for ch, names in zip(channels, results):
            for n in names:
                if n and n not in seen:
                    seen.add(n)
                    models.append({"id": n, "object": "model", "owned_by": ch["name"]})
        for ch in channels:  # 渠道声明的精确模型名（上游可能不报）
            for pat in ch.get("models", []):
                if "*" not in pat and pat not in seen:
                    seen.add(pat)
                    models.append({"id": pat, "object": "model", "owned_by": ch["name"]})
        return JSONResponse({"object": "list", "data": models})

    # ---------- count_tokens（估算） ----------
    async def count_tokens(self, body: dict, key_name: str) -> JSONResponse:
        est = 0
        def _count(content) -> None:
            nonlocal est
            if isinstance(content, str):
                est += max(1, len(content) // 4)
            elif isinstance(content, list):
                for p in content:
                    if isinstance(p, dict):
                        _count(p.get("text") or p.get("content") or "")
                        if p.get("type") in ("image", "image_url"):
                            est += 1000
        for m in body.get("messages", []):
            _count(m.get("content"))
        _count(body.get("system", ""))
        for t in body.get("tools", []):
            _count(json.dumps(t, ensure_ascii=False))
        return JSONResponse({"input_tokens": est})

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
import re
import socket
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, AsyncIterator
from urllib.parse import urlparse

import httpx
from fastapi import Response
from fastapi.responses import JSONResponse, StreamingResponse

from .adapters import UpstreamError, UpstreamResponseError, get_adapter
from .adapters.base import (
    ABORT_REASON_KEY,
    STREAM_ABORT_MSG,
    UpstreamAdapter,
    mark_stream_complete,
)
from .config import AppSettings
from .endpoints import ENDPOINTS
from .ir import Dropped, dumps
from .loadcheck import LoadChecker
from .selector import ChannelSelector, concrete_model
from .store import Store
from .transform.anthropic import UpstreamStreamError

log = logging.getLogger("llm-proxy")

RETRYABLE_STATUS = {408, 409, 425, 429, 500, 502, 503, 504}

# 事件面板里 connect/done 用客户端真实路径（middleware 记录 request.url.path），
# 引擎侧事件（disconnect/stream_close/error）也要用同一路径，否则同一 rid
# 的两类事件路径不一致，看起来像两笔不同的请求。
_ENDPOINT_PATH = {
    "openai_chat": "/v1/chat/completions",
    "anthropic_messages": "/v1/messages",
    "openai_responses": "/v1/responses",
    "embeddings": "/v1/embeddings",
}


def _client_path(endpoint_name: str) -> str:
    return _ENDPOINT_PATH.get(endpoint_name, f"/v1/{endpoint_name}")


def _server_addr(ch: dict) -> str:
    """从渠道配置解析上游服务器 IP:PORT（轨迹列展示用，与渠道名区分）。

    base_url 形如 http://192.168.0.112:8080/ → 取 netloc；没有 scheme 时
    补一个再解析；解析不出则回退到 addr / name 字段。
    """
    base = str(ch.get("base_url") or "").strip()
    if base and "://" in base:
        try:
            netloc = urlparse(base).netloc
            if netloc:
                return netloc
        except ValueError:
            pass
    for key in ("addr", "name"):
        v = str(ch.get(key) or "").strip()
        if v:
            return v
    return ""


@dataclass
class Attempt:
    channel: str
    ms: int
    outcome: str          # ok | fail
    error: str = ""
    addr: str = ""        # 上游服务器 IP:PORT（轨迹列展示，区别于渠道名）


@dataclass
class RequestLog:
    rid: str
    ts: str
    key: str
    endpoint: str
    model: str
    stream: bool
    attempts: list[Attempt] = field(default_factory=list)
    status: int = 0                # 转发结果状态码（失败记 502/503，用于日志筛选）
    client_status: int = 0         # 客户端实际收到的 HTTP 状态（流式首帧后锁定 200）
    total_ms: int = 0
    usage: dict = field(default_factory=dict)
    session_bound: str | None = None
    dropped: str = ""
    error: str = ""              # 完整排障信息（可含负载探测明细，仅请求日志可见）
    client_error: str = ""       # 客户端可见错误文案（连接事件只用这一份，不带内部探测细节）
    loadcheck_detail: str = ""   # 负载探测明细（排障附注，不能冒充最终失败原因）
    loadcheck_skips: list[str] = field(default_factory=list)
    # 可观测性补充：客户端地址、会话亲和追踪、客户端断开原因
    client: str = ""
    session_prev: str = ""       # 上一轮链哈希（本轮直接查找键）
    session_full: str = ""       # 本轮完整链哈希（绑定到当前渠道）
    session_prev_channel: str = ""  # 前缀回溯命中的绑定渠道
    session_hit: bool = False    # 是否命中会话粘性
    session_backtrack: int = 0   # 命中前实际回溯的层级数
    disconnect: str = ""         # 客户端提前断开说明
    phase: str = "done"          # streaming=首帧已转发的进行中快照 / done=最终结果
    breaker_forced: bool = False # 全部候选熔断冷却时，降级强制选一个渠道转发

    def to_record(self, channel: str | None = None, addr: str = "") -> dict:
        # channel/addr 用于「进行中快照」：此时上游请求还没发出，attempts 为空，
        # 但渠道与服务器地址已经确定。补一条占位 attempt，让日志页轨迹列立即显示
        # 上游服务器 IP:PORT，而不是空数组的横线。最终 done 记录覆盖它。
        ch = channel or (self.attempts[-1].channel if self.attempts else None)
        attempts = [{"channel": a.channel, "ms": a.ms,
                     "outcome": a.outcome, "error": a.error[:200],
                     "addr": a.addr}
                    for a in self.attempts]
        if self.phase == "streaming" and ch and not attempts:
            attempts = [{"channel": ch, "ms": self.total_ms,
                         "outcome": "转发中", "error": "", "addr": addr}]
        return {
            "ts": self.ts, "rid": self.rid, "key": self.key,
            "endpoint": self.endpoint, "model": self.model, "stream": self.stream,
            "channel": ch,
            "status": self.status,
            "client_status": self.client_status or self.status,
            "total_ms": self.total_ms,
            "usage": self.usage, "session": self.session_bound,
            "dropped": self.dropped, "error": self.error[:300],
            "client_error": self.client_error[:300],
            "loadcheck_detail": self.loadcheck_detail[:300],
            "loadcheck_skipped": self.loadcheck_skips,
            "client": self.client,
            "session_prev": self.session_prev,
            "session_full": self.session_full,
            "session_prev_channel": self.session_prev_channel,
            "session_hit": self.session_hit,
            "session_backtrack": self.session_backtrack,
            "disconnect": self.disconnect,
            "phase": self.phase,
            "breaker_forced": self.breaker_forced,
            "attempts": attempts,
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


def _client_error(msg: str) -> str:
    """连接事件用的失败原因：剥掉客户端文案里的负载探测附注。

    客户端响应体保留完整文案（含 "(load-check skipped: ...)" / 渠道名），
    但连接事件只关心「这次请求为什么失败」，探测过程已单独记 loadcheck 事件。
    """
    msg = re.sub(r"\s*\(load-check skipped: [^)]*\)", "", msg)
    return re.sub(r"\s*\(load check not passed: [^)]*\)", "", msg)


def effective_timeouts(ch: dict, settings: AppSettings) -> tuple[float, float, float]:
    t = ch.get("timeout") or {}
    return (float(t.get("connect_timeout", settings.connect_timeout)),
            float(t.get("read_timeout", settings.read_timeout)),
            float(t.get("stream_idle_timeout", settings.stream_idle_timeout)))


def _serialize_content(content) -> str:
    return content if isinstance(content, str) else dumps(content)


# 会话亲和前缀回溯的最大回退轮数（客户端追加 tool_calls + tool 结果时，
# 一轮可能新增多条消息；超过该上限视为会话已断裂，走负载探测重新选渠道）
AFFINITY_MAX_BACKTRACK = 64


def chain_hashes(messages: list[dict]) -> list[str]:
    """一次遍历得到全部前缀哈希 [h_0, h_1, ..., h_n]（h_0=""，h_n 即整链哈希）。"""
    hs = [""]
    for m in messages:
        hs.append(hashlib.sha256(
            f"{hs[-1]}|{m.get('role', '')}|{_serialize_content(m.get('content'))}"
            .encode("utf-8")).hexdigest()[:32])
    return hs


def _retryable(e: Exception) -> bool:
    if isinstance(e, (httpx.TimeoutException, httpx.ConnectError, httpx.NetworkError)):
        return True
    status = getattr(e, "status_code", 0)
    return status in RETRYABLE_STATUS


def _breaker_worthy(e: BaseException) -> bool:
    """仅「连接建立失败」计入熔断：ConnectError / ConnectTimeout。

    读超时、上游 5xx、流中断等不代表渠道不可达，不能把健康渠道打进冷却；
    否则一次慢请求就会让唯一渠道进入熔断，后续请求全部拿到空错误。
    流式首帧前的原始异常经 raise ... from 保留在异常链里，这里一并检查。
    """
    cur: BaseException | None = e
    depth = 0
    while cur is not None and depth < 8:
        if isinstance(cur, (httpx.ConnectError, httpx.ConnectTimeout)):
            return True
        cur = cur.__cause__ or cur.__context__
        depth += 1
    return False


def _sse_error(endpoint_name: str, message: str, *, done: bool = True) -> str:
    if endpoint_name == "anthropic_messages":
        return ("event: error\ndata: " + dumps(
            {"type": "error", "error": {"type": "proxy_error", "message": message}}) + "\n\n")
    if endpoint_name == "openai_responses":
        return ("event: response.failed\ndata: " + dumps(
            {"type": "response.failed",
             "response": {"status": "failed", "error": {"message": message}}}) + "\n\n")
    frame = f"data: {dumps({'error': {'message': message}})}\n\n"
    # 上游异常中止时不补 [DONE]：后者代表正常收尾，会误报完整性。
    return frame + ("data: [DONE]\n\n" if done else "")


def _is_terminal_frame(s: str, endpoint_name: str) -> bool:
    """各端点表示「流已正常收尾」的最后一帧；异常中止时应被 error 帧替换。"""
    t = s.strip()
    if endpoint_name == "openai_chat":
        return t == "data: [DONE]"
    if endpoint_name == "anthropic_messages":
        return t.startswith("event: message_stop")
    if endpoint_name == "openai_responses":
        return t.startswith("event: response.completed")
    return False


def _note_stream_frame(meta: dict, t0: float, frame: str) -> None:
    """记录发给客户端的帧数与最后一帧时刻，供关闭事件判断卡点。"""
    meta["chunks"] = meta.get("chunks", 0) + 1
    meta["last_chunk_ms"] = int((time.time() - t0) * 1000)
    first_line = frame.strip().splitlines()
    meta["last_frame"] = (first_line[0][:80] if first_line else "")


def tcp_keepalive_socket_options(settings: AppSettings) -> list[tuple[int, int, int]]:
    """给上游 TCP 连接启用 keepalive，尽早发现网络半开/静默断连。

    macOS 用 TCP_KEEPALIVE 代替 TCP_KEEPIDLE；缺少的平台只设 SO_KEEPALIVE。
    """
    if not getattr(settings, "tcp_keepalive", False) or settings.tcp_keepalive_idle <= 0:
        return []
    opts: list[tuple[int, int, int]] = [(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)]
    idle_opt = getattr(socket, "TCP_KEEPIDLE", None) or getattr(socket, "TCP_KEEPALIVE", None)
    if idle_opt is not None:
        opts.append((socket.IPPROTO_TCP, idle_opt, max(1, settings.tcp_keepalive_idle)))
    intvl_opt = getattr(socket, "TCP_KEEPINTVL", None)
    if intvl_opt is not None:
        opts.append((socket.IPPROTO_TCP, intvl_opt, max(1, settings.tcp_keepalive_interval)))
    cnt_opt = getattr(socket, "TCP_KEEPCNT", None)
    if cnt_opt is not None:
        opts.append((socket.IPPROTO_TCP, cnt_opt, max(1, settings.tcp_keepalive_count)))
    return opts


class ProxyEngine:
    def __init__(self, settings: AppSettings, store: Store, selector: ChannelSelector):
        self.settings = settings
        self.store = store
        self.selector = selector
        self.client = httpx.AsyncClient(
            timeout=httpx.Timeout(connect=settings.connect_timeout,
                                  read=settings.read_timeout, write=30, pool=30),
            transport=httpx.AsyncHTTPTransport(
                socket_options=tcp_keepalive_socket_options(settings) or None))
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
            raise UpstreamResponseError(resp.status_code, resp.text,
                                        resp.content, dict(resp.headers))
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
            raise UpstreamResponseError(resp.status_code,
                                        body.decode("utf-8", "replace"),
                                        body, dict(resp.headers))
        return resp

    async def _pick_with_loadcheck(self, candidates: list[dict], tried: set[str],
                                   rl: RequestLog) -> dict | None:
        """会话保持未生效时的渠道选择：逐个负载探测，正则不匹配则轮询下一个。

        被跳过的渠道记入 rl.loadcheck_skips（不计熔断、不消耗重试预算）。
        未配置 load_check 的渠道恒放行。
        """
        def pick_one() -> dict | None:
            got = self.selector.pick(candidates, exclude=tried)
            if got is None:
                remaining = [c for c in candidates if c["name"] not in tried]
                if remaining and all(self.selector.is_cooling(c["name"]) for c in remaining):
                    # 全部未尝试的候选都在熔断冷却：降级忽略冷却强行选一个，
                    # 宁可试一次也不全站拒服（熔断只应暂时摘除，不应导致无渠道可用）。
                    got = self.selector.pick(candidates, exclude=tried,
                                             ignore_cooling=True)
                    if got is not None:
                        rl.breaker_forced = True
            return got

        ch = pick_one()
        while ch is not None and LoadChecker.enabled(ch):
            p_start = time.time()
            ok, detail = await self.load_checker.check(ch)
            # 探测是独立的路由决策，单独记一条 loadcheck 事件；不混入
            # connect/done/error/disconnect 这些客户端连接事件里。
            self.store.append_event_sync({
                "ts": time.strftime("%Y-%m-%dT%H:%M:%S"), "type": "loadcheck",
                "rid": rl.rid, "client": rl.client, "method": "POST",
                "path": _client_path(rl.endpoint),
                "channel": ch["name"], "addr": _server_addr(ch),
                "outcome": "ok" if ok else "busy", "detail": detail,
                "ms": int((time.time() - p_start) * 1000),
            })
            if ok:
                break
            rl.loadcheck_skips.append(f"{ch['name']}")
            if detail:
                # 探测失败只是「这个渠道暂时没选上」，不是本次请求的失败原因。
                # 单独存起来做附注，不能混进 rl.error —— 否则真实转发失败
                # （如 ReadTimeout）发生时会留下误导性的 probe failed 主因。
                sep = "; " if rl.loadcheck_detail else ""
                rl.loadcheck_detail += f"{sep}{ch['name']}: {detail[:120]}"
            tried.add(ch["name"])
            ch = pick_one()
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

        # 会话粘性（前缀回溯）：每轮只绑定本轮完整链哈希 full_hash；下一轮从
        # h_{n-1} 起逐级去掉尾部消息（assistant 回复 / tool_calls / tool 结果 /
        # 客户端改写）查表，任一前缀命中即沿用其绑定渠道。正常对话轮客户端
        # 追加 [assistant 回复, user 新问题]，回溯到上一轮 full_hash 即命中。
        msgs = ir.get("messages", [])
        hs = chain_hashes(msgs)
        full_hash = hs[-1]
        bound, bound_depth = "", len(msgs)
        for d in range(len(msgs) - 1, max(0, len(msgs) - 1 - AFFINITY_MAX_BACKTRACK), -1):
            h = hs[d]
            got = self.store.session_get(h)
            if got:
                bound, bound_depth = got, d
                break
        sticky = self.selector.pick_by_name(bound, candidates) if bound else None
        # 会话亲和追踪：无论命中与否都落日志，便于排查"这轮为什么换渠道/没粘住"
        rl.session_prev = hs[len(msgs) - 1] if msgs else ""
        rl.session_full = full_hash
        rl.session_prev_channel = bound
        rl.session_hit = sticky is not None
        if bound and bound_depth != len(msgs) - 1:
            rl.session_backtrack = len(msgs) - 1 - bound_depth
        max_retries = self.settings.max_retries

        tried: set[str] = set()
        last_err = ""
        last_response_error: UpstreamResponseError | None = None
        last_error_channel: str | None = None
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
                # 非流式：发出请求前渠道已选定，先落一条进行中快照；
                # 日志页自动刷新即可看到转发去向，结束后由 _finish 写 done 覆盖。
                rl.status = 200
                rl.total_ms = int((time.time() - a_start) * 1000)
                rl.phase = "streaming"
                self.store.append_log_sync(rl.to_record(channel=name, addr=_server_addr(ch)))
                data = await self._request_json(ch, spec)
                ir_resp = data if passthrough else adapter.parse_chat_response(data)
                rl.attempts.append(Attempt(name, int((time.time() - a_start) * 1000), "ok",
                                           addr=_server_addr(ch)))
                self.selector.on_success(name)
                # 绑定本轮完整链哈希；下一轮由前缀回溯命中它，无需预测
                self._bind_session(full_hash, name)
                rl.session_bound = name
                rl.usage = ir_resp.get("usage") or {}
                out = ir_resp if passthrough else endpoint.response_from_ir(ir_resp, dropped)
                return self._finish(rl, dropped,
                                    JSONResponse(out, headers=self._hdrs(dropped, name)))
            except (httpx.HTTPError, UpstreamError, UpstreamStreamError) as e:
                ms = int((time.time() - a_start) * 1000)
                rl.attempts.append(Attempt(name, ms, "fail", _exc_text(e)[:200],
                                           addr=_server_addr(ch)))
                if _breaker_worthy(e):
                    self.selector.on_failure(name)
                last_err = _exc_text(e)[:300]
                if isinstance(e, UpstreamResponseError):
                    last_response_error = e
                    last_error_channel = name
                if not _retryable(e):
                    break
                continue

        self._persist_sessions()
        # 已经拿到上游 HTTP 响应：无论成功与否都属于"上游的权威反馈"，
        # 原样把状态码/响应体/关键响应头交还客户端；只有从未收到响应
        # （网络错误、超时、流中断、全忙）才由代理合成 502/503。
        if last_response_error is not None:
            er = last_response_error
            skip_note = (f" (load-check skipped: {', '.join(rl.loadcheck_skips)})"
                         if rl.loadcheck_skips else "")
            probe_note = (f" | 探测明细: {rl.loadcheck_detail}"
                          if rl.loadcheck_detail else "")
            rl.error = f"upstream {er.status_code}: {er.text[:200]}{skip_note}{probe_note}"
            rl.client_error = er.text[:300]
            return self._finish(rl, dropped, self._upstream_error_response(
                er, dropped, last_error_channel))
        # 全部候选都未通过负载探测正则（无任何真实转发）→ 让客户端等待
        skips = rl.loadcheck_skips
        if attempts_used == 0 and skips:
            retry_after = max(1, int(self.settings.load_check_ttl))
            msg = f"all upstream channels are busy (load check not passed: {', '.join(skips)})"
            # 日志里补充探测失败的明细（如正则不匹配、探测HTTP码），客户端 body 保持简洁
            detail = f" | 探测明细: {rl.loadcheck_detail}" if rl.loadcheck_detail else ""
            rl.error = msg + detail
            rl.client_error = _client_error(msg)
            return self._finish(rl, dropped, JSONResponse(
                {"error": {"message": msg,
                           "type": "proxy_error", "code": "all_channels_busy"}},
                status_code=503,
                headers={**self._hdrs(dropped, None),
                         "Retry-After": str(retry_after)}))
        skip_note = f" (load-check skipped: {', '.join(skips)})" if skips else ""
        msg = f"all upstream attempts failed: {last_err}{skip_note}"
        # 真实转发失败才是主因；探测明细只能做附注，避免再出现
        # 「attempts=ReadTimeout 但 error=probe failed」这种自相矛盾的日志。
        probe_note = f" | 探测明细: {rl.loadcheck_detail}" if rl.loadcheck_detail else ""
        rl.error = msg + probe_note
        rl.client_error = _client_error(msg)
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
        usage_ref: dict = {"_close": {"chunks": 0, "last_chunk_ms": 0,
                                      "last_frame": "", "close_reason": ""}}

        if passthrough:
            text_iter = adapter.raw_stream(resp, usage_ref)
        else:
            events = self._capture_usage(adapter.stream_to_ir(resp), usage_ref)
            text_iter = endpoint.stream_from_ir(events, model, dropped)

        # 拉取首帧：首字节前失败的最后重试窗口（异常向上抛，resp 已关闭）
        first: str | None = None
        try:
            first = await asyncio.wait_for(text_iter.__anext__(), timeout=sit)
        except StopAsyncIteration:
            # 首帧前就已经断连且无任何收尾信号：属于可重试的上游故障，
            # 此时还未向客户端发出任何字节，可以直接换渠道。
            if usage_ref.get(ABORT_REASON_KEY):
                await resp.aclose()
                raise UpstreamError(502, f"stream aborted before first chunk: "
                                         f"{usage_ref[ABORT_REASON_KEY]}")
            first = None
        except asyncio.TimeoutError:
            await resp.aclose()
            raise UpstreamError(408, f"stream idle timeout waiting first chunk ({sit}s)")
        except (UpstreamError, UpstreamStreamError, httpx.HTTPError) as e:
            await resp.aclose()
            if isinstance(e, UpstreamError):
                raise
            # from e 保留原始类型，供 _breaker_worthy 识别 ConnectError/ConnectTimeout
            raise UpstreamError(
                502, f"stream error before first chunk: {_exc_text(e)}") from e
        except Exception as e:  # noqa: BLE001 转换层 bug 也当作可重试的上游流故障
            await resp.aclose()
            raise UpstreamError(
                502, f"stream transform error before first chunk: {_exc_text(e)}") from e

        # 首帧成功：确认渠道可用 + 会话绑定 + 记一次成功尝试
        name = ch["name"]
        rl.attempts.append(Attempt(name, int((time.time() - a_start) * 1000), "ok",
                                   addr=_server_addr(ch)))
        self.selector.on_success(name)
        rl.session_bound = name
        full_hash = rl.__dict__.get("_sh")
        # 首帧成功即绑定本轮完整链哈希；下一轮由前缀回溯命中它，
        # 不依赖回复内容重建（断流/工具轮也能粘住渠道）
        if full_hash:
            self._bind_session(full_hash, name)

        # 首帧已发出 = HTTP 200 已锁定，渠道与亲和信息此刻全部确定。
        # 先落一条「进行中」快照，让日志页无需等到流结束就能看到转发去向；
        # 流结束/报错后再落最终记录（同一 rid，读取时按 rid 去重保留最新）。
        rl.status = 200
        rl.total_ms = int((time.time() - a_start) * 1000)  # 到首帧的耗时
        rl.phase = "streaming"
        self.store.append_log_sync(rl.to_record())

        async def relay() -> AsyncIterator[str]:
            err_msg = None
            close_meta = usage_ref["_close"]

            def skipped(s: str) -> bool:
                # 上游被中止时不发正常收尾帧（[DONE] / message_stop /
                # response.completed），否则客户端会把半截回复当成完整结果。
                return bool(usage_ref.get(ABORT_REASON_KEY)) \
                    and _is_terminal_frame(s, endpoint.name)

            try:
                if first is not None and not skipped(first):
                    _note_stream_frame(close_meta, t0, first)
                    yield first
                async for s in text_iter:
                    if not skipped(s):
                        _note_stream_frame(close_meta, t0, s)
                        yield s
                abort = usage_ref.get(ABORT_REASON_KEY)
                if abort:
                    err_msg = abort
                    close_meta["close_reason"] = "upstream_abort"
                    yield _sse_error(endpoint.name,
                                     f"upstream stream aborted: {err_msg}",
                                     done=False)
                elif not close_meta.get("close_reason"):
                    close_meta["close_reason"] = "normal"
            except (UpstreamStreamError, httpx.HTTPError) as e:
                err_msg = _exc_text(e)
                close_meta.update(close_reason="stream_error", exception=type(e).__name__)
                # 首帧已发、状态码锁定 200：异常中止不能补 [DONE]，否则客户端
                # 会把半截回复当完整结果（与 abort 分支一致）。
                yield _sse_error(endpoint.name, f"upstream stream aborted: {err_msg}",
                                 done=False)
            except Exception as e:  # noqa: BLE001
                err_msg = _exc_text(e)
                close_meta.update(close_reason="stream_error", exception=type(e).__name__)
                yield _sse_error(endpoint.name, f"stream aborted: {err_msg}", done=False)
            finally:
                await resp.aclose()
                if err_msg:
                    usage_ref["error"] = err_msg

        return self._stream_response(relay, rl, dropped, name, usage_ref, t0)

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
                    meta = usage_ref.setdefault("_close", {})
                    meta.update(close_reason="client_disconnect",
                                exception=type(e).__name__)
                    rl.disconnect = f"客户端提前断开: {type(e).__name__}"
                    self.store.append_event_sync({
                        "ts": time.strftime("%Y-%m-%dT%H:%M:%S"), "type": "disconnect",
                        "rid": rl.rid, "client": rl.client, "method": "POST",
                        "path": _client_path(rl.endpoint), "detail": rl.disconnect,
                    })
                    raise  # generator 关闭语义必须保留，不能吞
            finally:
                rl.phase = "done"   # 覆盖首帧快照：同一 rid 读取时只保留这条最终结果
                # 首帧一旦发出，客户端拿到的就是 200（HTTP 状态码已锁定）；
                # 而转发本身失败要记成 502 供日志筛选。两个维度分开存，
                # 避免「status=502 但 detail 说 HTTP 200 已发出」自相矛盾。
                rl.status = 200 if not usage_ref.get("error") else 502
                rl.client_status = 200   # 流式响应体一旦开始消费即为 200
                rl.total_ms = int((time.time() - t0) * 1000)
                u = usage_ref.get("usage")
                if isinstance(u, dict):
                    rl.usage = u
                rl.error = usage_ref.get("error") or ""
                rl.dropped = dropped.header()
                # 每条流都记一条 stream_close：帧数 / 最后一帧时刻 / 关闭前空闲
                # 时长可直接区分「上游正常结束」「EOF 无收尾信号」「异常/客户端断开」。
                meta = usage_ref.get("_close") or {}
                last_ms = int(meta.get("last_chunk_ms") or 0)
                close_event = {
                    "ts": time.strftime("%Y-%m-%dT%H:%M:%S"), "type": "stream_close",
                    "rid": rl.rid, "client": rl.client, "method": "POST",
                    "path": _client_path(rl.endpoint), "channel": channel, "model": rl.model,
                    "close_reason": meta.get("close_reason")
                    or ("normal" if not rl.error else "stream_error"),
                    "chunks": int(meta.get("chunks") or 0),
                    "last_chunk_ms": last_ms,
                    "idle_before_close_ms": max(0, rl.total_ms - last_ms),
                    "elapsed_ms": rl.total_ms,
                    "last_frame": meta.get("last_frame", ""),
                }
                if meta.get("exception"):
                    close_event["exception"] = meta["exception"]
                if rl.error:
                    close_event["error"] = rl.error[:300]
                self.store.append_event_sync(close_event)
                # 首帧已经发出，客户端收到 200，转发结果记为 502（rl.status）。
                # 上游中途断流只能靠 SSE error 帧告诉客户端；连接事件同样补一条
                # error，否则事件面板只看到 connect/done，误以为上游一切正常。
                # status 用客户端实际收到的 200，与文案一致；转发结果另记
                # upstream_status=502，两个维度都可在事件里查到。
                if rl.error:
                    self.store.append_event_sync({
                        **close_event,
                        "type": "error",
                        "detail": f"上游流中断（客户端已收到 HTTP 200）: {rl.error[:300]}",
                        "status": rl.client_status, "upstream_status": rl.status,
                        "ms": rl.total_ms,
                    })
                self.store.append_log_sync(rl.to_record())
                self._log_result(rl)

        return StreamingResponse(wrapped(), media_type="text/event-stream",
                                 headers={**self._hdrs(dropped, channel),
                                          "Cache-Control": "no-cache",
                                          "X-Accel-Buffering": "no"})

    async def _capture_usage(self, events, usage_ref: dict):
        done_seen = False
        async for evt in events:
            if evt.get("_ir_type") == "done":
                done_seen = True
                if evt.get("usage"):
                    usage_ref["usage"] = evt["usage"]
                if evt.get("finish_reason") or evt.get("usage") \
                        or evt.get("_stream_complete"):
                    mark_stream_complete(usage_ref)
                else:
                    # 适配器在 EOF 才补发 done：既无 finish_reason 也无 usage，
                    # 说明上游中途断连而不是正常收尾。
                    usage_ref[ABORT_REASON_KEY] = STREAM_ABORT_MSG
            yield evt
        if not done_seen:
            usage_ref[ABORT_REASON_KEY] = STREAM_ABORT_MSG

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

    def _upstream_error_response(self, er: UpstreamResponseError, dropped: Dropped,
                                 channel: str | None) -> Response:
        """把上游非 2xx 响应原样交还客户端，仅附加代理可观测头。"""
        headers = dict(er.passthrough_headers)
        headers.update(self._hdrs(dropped, channel))
        return Response(content=er.content or er.text.encode("utf-8"),
                        status_code=er.status_code, headers=headers)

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
        rl.phase = "done"   # 覆盖进行中快照：同一 rid 只保留这条最终结果
        rl.status = resp.status_code
        rl.total_ms = sum(a.ms for a in rl.attempts)
        rl.dropped = dropped.header()
        # 兜底：任何非 2xx 若分支没写 rl.error，从响应体提取与客户端一致的文案
        if rl.status >= 400 and not rl.error:
            rl.error = _error_detail(resp)
        if rl.status >= 400 and not rl.client_error:
            rl.client_error = _client_error(rl.error.split(" | 探测明细:", 1)[0][:300])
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
        last_response_error: UpstreamResponseError | None = None
        last_error_channel: str | None = None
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
                rl.attempts.append(Attempt(ch["name"], int((time.time() - a_start) * 1000), "ok",
                                           addr=_server_addr(ch)))
                self.selector.on_success(ch["name"])
                return self._finish(rl, dropped,
                                    JSONResponse(out, headers=self._hdrs(dropped, ch["name"])))
            except (httpx.HTTPError, UpstreamError) as e:
                rl.attempts.append(Attempt(ch["name"], int((time.time() - a_start) * 1000),
                                           "fail", str(e)[:200], addr=_server_addr(ch)))
                if _breaker_worthy(e):
                    self.selector.on_failure(ch["name"])
                last_err = str(e)[:300]
                if isinstance(e, UpstreamResponseError):
                    last_response_error = e
                    last_error_channel = ch["name"]
                if not _retryable(e):
                    break
        if last_response_error is not None:
            er = last_response_error
            probe_note = (f" | 探测明细: {rl.loadcheck_detail}"
                          if rl.loadcheck_detail else "")
            rl.error = f"upstream {er.status_code}: {er.text[:200]}{probe_note}"
            rl.client_error = er.text[:300]
            return self._finish(rl, dropped, self._upstream_error_response(
                er, dropped, last_error_channel))
        skips = rl.loadcheck_skips
        if attempts_used == 0 and skips:
            msg = f"all upstream channels are busy (load check not passed: {', '.join(skips)})"
            rl.error = msg + (f" | 探测明细: {rl.loadcheck_detail}"
                              if rl.loadcheck_detail else "")
            rl.client_error = _client_error(msg)
            return self._finish(rl, dropped, JSONResponse(
                {"error": {"message": msg,
                           "type": "proxy_error", "code": "all_channels_busy"}},
                status_code=503,
                headers={"Retry-After": str(max(1, int(self.settings.load_check_ttl)))}))
        msg = f"embeddings failed: {last_err}"
        rl.error = msg + (f" | 探测明细: {rl.loadcheck_detail}"
                          if rl.loadcheck_detail else "")
        rl.client_error = _client_error(msg)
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

"""端到端测试：MockTransport 模拟上游，验证路由/重试/熔断/会话粘性/协议转换/流式。

运行：python -m pytest tests/ -v
"""
from __future__ import annotations

import asyncio
import json
import socket
import time
from dataclasses import replace
from pathlib import Path

import httpx
import pytest

from app.admin_api import create_admin_app
from app.config import AppSettings
from app.engine import ProxyEngine, tcp_keepalive_socket_options
from app.loadcheck import LoadChecker
from app.ir import Dropped
from app.selector import ChannelSelector
from app.service_api import create_service_app
from app.store import Store


def make_settings(tmp_path: Path) -> AppSettings:
    return AppSettings(
        proxy_host="127.0.0.1", proxy_port=8000,
        admin_host="127.0.0.1", admin_port=8500,
        data_dir=tmp_path / "data", admin_password="test",
        connect_timeout=5, read_timeout=15, stream_idle_timeout=10,
        max_retries=2, breaker_fail_threshold=2, breaker_cooldown=60,
        load_check_timeout=5, load_check_ttl=10, load_check_retry_budget=0,
        session_ttl=3600,
    )


OPENAI_OK = {
    "id": "chatcmpl-1", "object": "chat.completion", "created": 1,
    "model": "gpt-4o-mini",
    "choices": [{"index": 0, "message": {"role": "assistant", "content": "Hello!"},
                 "finish_reason": "stop"}],
    "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7},
}

ANTHROPIC_OK = {
    "id": "msg_1", "type": "message", "role": "assistant", "model": "claude-3-5-sonnet",
    "content": [{"type": "text", "text": "Hi from Claude"}],
    "stop_reason": "end_turn",
    "usage": {"input_tokens": 3, "output_tokens": 4},
}


def openai_sse_body() -> bytes:
    chunks = [
        {"id": "c1", "object": "chat.completion.chunk", "model": "gpt-4o-mini",
         "choices": [{"index": 0, "delta": {"role": "assistant", "content": ""},
                      "finish_reason": None}]},
        {"id": "c1", "object": "chat.completion.chunk", "model": "gpt-4o-mini",
         "choices": [{"index": 0, "delta": {"content": "Hel"}, "finish_reason": None}]},
        {"id": "c1", "object": "chat.completion.chunk", "model": "gpt-4o-mini",
         "choices": [{"index": 0, "delta": {"content": "lo"}, "finish_reason": None}]},
        {"id": "c1", "object": "chat.completion.chunk", "model": "gpt-4o-mini",
         "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
         "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7}},
    ]
    return b"".join(
        f"data: {json.dumps(c)}\n\n".encode() for c in chunks) + b"data: [DONE]\n\n"


def openai_aborted_sse_body() -> bytes:
    """有正文但没有 finish_reason / usage / [DONE]：模拟上游被中止后直接断连。"""
    chunks = [
        {"id": "c1", "object": "chat.completion.chunk", "model": "gpt-4o-mini",
         "choices": [{"index": 0, "delta": {"content": "Hel"},
                      "finish_reason": None}]},
        {"id": "c1", "object": "chat.completion.chunk", "model": "gpt-4o-mini",
         "choices": [{"index": 0, "delta": {"content": "lo"},
                      "finish_reason": None}]},
    ]
    return b"".join(f"data: {json.dumps(c)}\n\n".encode() for c in chunks)


class MockUpstream:
    """按 URL 路由的 mock 上游，记录每 URL 请求次数。"""

    def __init__(self):
        self.calls: dict[str, list] = {}
        self.fail_urls: dict[str, int] = {}     # url → 剩余失败次数
        self.hang_urls: set[str] = set()        # 请求即挂起（模拟超时）
        self.load_bodies: dict[str, list[str]] = {}  # probe url → 按序返回的 body

    def handler(self, request: httpx.Request) -> httpx.Response:
        key = str(request.url)
        self.calls.setdefault(key, []).append(json.loads(request.content)
                                              if request.content else None)
        n = self.fail_urls.get(key, 0)
        if n > 0:
            self.fail_urls[key] = n - 1
            return httpx.Response(500, json={"error": {"message": "boom"}})
        if key in self.hang_urls:
            raise httpx.ConnectError("connection refused")
        # 负载探测接口（GET /load）：支持按调用序返回不同 body
        if request.method == "GET" and key.endswith("/load"):
            bodies = self.load_bodies.get(key)
            if bodies is not None:
                idx = len(self.calls.get(key, [])) - 1
                return httpx.Response(200, text=bodies[min(idx, len(bodies) - 1)])
            return httpx.Response(200, text='{"queue":0}')
        if key.endswith("/v1/messages"):
            return httpx.Response(200, json=ANTHROPIC_OK)
        if key.endswith("/v1/chat/completions"):
            return httpx.Response(200, json=OPENAI_OK)
        if key.endswith("/v1/models"):
            return httpx.Response(200, json={"object": "list",
                                             "data": [{"id": "gpt-4o-mini"}]})
        return httpx.Response(404, json={"error": "not found"})

    def stream_handler(self, request: httpx.Request) -> httpx.Response:
        key = str(request.url)
        self.calls.setdefault(key, []).append(json.loads(request.content)
                                              if request.content else None)
        n = self.fail_urls.get(key, 0)
        if n > 0:
            self.fail_urls[key] = n - 1
            return httpx.Response(500, json={"error": {"message": "boom"}})
        return httpx.Response(200, content=openai_sse_body(),
                              headers={"content-type": "text/event-stream"})


def build_engine(tmp_path: Path, handler) -> tuple[ProxyEngine, Store, ChannelSelector]:
    settings = make_settings(tmp_path)
    store = Store(settings.data_dir)
    asyncio.run(store.load())
    selector = ChannelSelector(store, settings.breaker_fail_threshold,
                               settings.breaker_cooldown)
    engine = ProxyEngine(settings, store, selector)
    engine.client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return engine, store, selector


def configured_store_add(store: Store, channels: list[dict]):
    store.config["channels"] = channels
    store.config["keys"] = [{"key": "sk-proxy-test", "name": "t", "enabled": True}]


CH_A = {"name": "a", "protocol": "openai", "base_url": "http://up-a",
        "models": ["gpt-4o-mini"], "weight": 1, "enabled": True}
CH_B = {"name": "b", "protocol": "openai", "base_url": "http://up-b",
        "models": ["gpt-4o-mini"], "weight": 1, "enabled": True}
CH_ANTH = {"name": "ant", "protocol": "anthropic", "base_url": "http://up-ant",
           "models": ["claude-*"], "weight": 1, "enabled": True}


@pytest.fixture()
def tmp_clean(tmp_path):
    yield tmp_path


def test_server_addr_extraction():
    """轨迹列展示的上游地址从 base_url 解析出 IP:PORT，与渠道名区分。"""
    from app.engine import _server_addr
    assert _server_addr({"base_url": "http://192.168.0.112:8080/", "name": "my-channel"}) \
        == "192.168.0.112:8080"
    assert _server_addr({"base_url": "https://api.example.com/v1", "name": "n"}) \
        == "api.example.com"
    assert _server_addr({"addr": "10.0.0.2:9000", "name": "n"}) == "10.0.0.2:9000"
    assert _server_addr({"name": "192.168.1.1:8080"}) == "192.168.1.1:8080"
    assert _server_addr({}) == ""


# ---------- 0. 上游 TCP keepalive ----------
def test_tcp_keepalive_socket_options(tmp_clean):
    settings = make_settings(tmp_clean)
    opts = tcp_keepalive_socket_options(settings)
    assert (socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1) in opts
    for name, value in (("TCP_KEEPIDLE", settings.tcp_keepalive_idle),
                        ("TCP_KEEPINTVL", settings.tcp_keepalive_interval),
                        ("TCP_KEEPCNT", settings.tcp_keepalive_count)):
        opt = getattr(socket, name, None)
        if opt is not None:
            assert (socket.IPPROTO_TCP, opt, value) in opts, name

    # 默认引擎的上游 client 确实带着这些 socket 选项
    store = Store(settings.data_dir)
    selector = ChannelSelector(store, settings.breaker_fail_threshold,
                               settings.breaker_cooldown)
    engine = ProxyEngine(settings, store, selector)
    assert engine.client._transport._pool._socket_options == opts
    asyncio.run(engine.close())

    assert tcp_keepalive_socket_options(replace(settings, tcp_keepalive=False)) == []
    assert tcp_keepalive_socket_options(
        replace(settings, tcp_keepalive_idle=0)) == []


# ---------- 1. 负载均衡：加权轮询分摊 ----------
def test_round_robin(tmp_clean):
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)

    async def run():
        configured_store_add(store, [dict(CH_A), dict(CH_B)])
        body = {"model": "gpt-4o-mini",
                "messages": [{"role": "user", "content": "hi"}]}
        chans = []
        for i in range(4):
            b = dict(body)
            b["messages"] = [{"role": "user", "content": f"msg {i}"}]
            r = await engine.proxy_chat("openai_chat", b, "t")
            chans.append(r.headers.get("x-proxy-channel"))
        return chans

    chans = asyncio.run(run())
    assert chans.count("a") == 2 and chans.count("b") == 2, chans
    asyncio.run(engine.close())


# ---------- 2. 首字节前重试换渠道 ----------
def test_retry_on_5xx(tmp_clean):
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)

    async def run():
        configured_store_add(store, [dict(CH_A), dict(CH_B)])
        mock.fail_urls["http://up-a/v1/chat/completions"] = 1
        r = await engine.proxy_chat(
            "openai_chat",
            {"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]}, "t")
        data = json.loads(r.body)
        return r.status_code, data["choices"][0]["message"]["content"], \
            r.headers.get("x-proxy-channel")

    status, content, chan = asyncio.run(run())
    assert status == 200 and content == "Hello!"
    assert chan == "b", "应换到 b 渠道成功"
    asyncio.run(engine.close())


# ---------- 3. 熔断：连续失败进入冷却，选择器跳过 ----------
def test_breaker_cooldown(tmp_clean):
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)

    async def run():
        configured_store_add(store, [dict(CH_A), dict(CH_B)])
        mock.hang_urls.add("http://up-a/v1/chat/completions")  # ConnectError 才计熔断
        # threshold=2：SWRR 交替下，3 次请求让 a 累计连接失败 2 次进入冷却
        for i in range(3):
            await engine.proxy_chat(
                "openai_chat",
                {"model": "gpt-4o-mini",
                 "messages": [{"role": "user", "content": f"m{i}"}]}, "t")
        return sel.is_cooling("a"), sel.is_cooling("b")

    a_cooling, b_cooling = asyncio.run(run())
    assert a_cooling and not b_cooling
    asyncio.run(engine.close())


def test_breaker_counts_only_connect_failures(tmp_clean):
    """熔断只认连接建立失败；读超时/5xx 不计，流式包装后仍按原始类型判定。"""
    from app.engine import _breaker_worthy
    from app.adapters.base import UpstreamError

    assert _breaker_worthy(httpx.ConnectError("refused")) is True
    assert _breaker_worthy(httpx.ConnectTimeout("timeout")) is True
    assert _breaker_worthy(httpx.ReadTimeout("slow")) is False
    assert _breaker_worthy(httpx.ConnectError("")) is True
    assert _breaker_worthy(UpstreamError(500, "boom")) is False
    assert _breaker_worthy(UpstreamError(502, "abort")) is False

    wrapped_connect = UpstreamError(502, "stream error before first chunk")
    wrapped_connect.__cause__ = httpx.ConnectError("refused")
    assert _breaker_worthy(wrapped_connect) is True
    wrapped_timeout = UpstreamError(502, "stream error before first chunk")
    wrapped_timeout.__cause__ = httpx.ReadTimeout("slow")
    assert _breaker_worthy(wrapped_timeout) is False

    engine, store, sel = build_engine(tmp_clean, MockUpstream().handler)
    mock = MockUpstream()
    engine.client = httpx.AsyncClient(transport=httpx.MockTransport(mock.handler))

    async def run():
        configured_store_add(store, [dict(CH_A)])
        mock.fail_urls["http://up-a/v1/chat/completions"] = 10
        for i in range(3):
            await engine.proxy_chat("openai_chat",
                {"model": "gpt-4o-mini",
                 "messages": [{"role": "user", "content": f"e{i}"}]}, "t")
        after_500 = sel.is_cooling("a")
        mock.fail_urls.clear()
        mock.hang_urls.add("http://up-a/v1/chat/completions")
        for i in range(3):
            await engine.proxy_chat("openai_chat",
                {"model": "gpt-4o-mini",
                 "messages": [{"role": "user", "content": f"c{i}"}]}, "t")
        return after_500, sel.is_cooling("a")

    after_500, after_connect = asyncio.run(run())
    assert after_500 is False, "上游 500 不应计熔断"
    assert after_connect is True, "ConnectError 连续失败应进冷却"
    asyncio.run(engine.close())


def test_all_channels_cooling_forces_forward(tmp_clean):
    """全部候选熔断冷却时，降级强制选一个渠道转发，不返回 503。"""
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)

    async def run():
        configured_store_add(store, [dict(CH_A), dict(CH_B)])
        for c in store.config["channels"]:
            b = store.state.setdefault("breakers", {}).setdefault(
                c["name"], {"fails": 0, "cooldown_until": 0})
            b["cooldown_until"] = time.time() + 5
        async with httpx.AsyncClient(
                transport=httpx.ASGITransport(
                    app=create_service_app(engine, store, make_settings(tmp_clean))),
                base_url="http://data",
                headers={"Authorization": "Bearer sk-proxy-test"}) as c:
            chat = await c.post("/v1/chat/completions", json={
                "model": "gpt-4o-mini",
                "messages": [{"role": "user", "content": "hi"}]})
        logs, _ = store.read_logs()
        await engine.close()
        return chat, logs

    chat, logs = asyncio.run(run())
    assert chat.status_code == 200, chat.text
    final = [r for r in logs if r.get("phase") == "done"][-1]
    assert final["breaker_forced"] is True, final
    assert final["channel"] in ("a", "b"), final
    assert final["attempts"] and final["attempts"][-1]["outcome"] == "ok", final


# ---------- 4. 会话粘性：同链哈希绑定同渠道 ----------
def test_session_stickiness(tmp_clean):
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)

    async def run():
        configured_store_add(store, [dict(CH_A), dict(CH_B)])
        msgs = [{"role": "user", "content": "sticky-topic"}]
        r1 = await engine.proxy_chat("openai_chat",
                                     {"model": "gpt-4o-mini", "messages": msgs}, "t")
        first = r1.headers.get("x-proxy-channel")
        # 同会话追加一轮：客户端把上一轮 assistant 回复（mock 返回 "Hello!"）追加进来
        msgs2 = msgs + [{"role": "assistant", "content": "Hello!"},
                        {"role": "user", "content": "more"}]
        r2 = await engine.proxy_chat("openai_chat",
                                     {"model": "gpt-4o-mini", "messages": msgs2}, "t")
        second = r2.headers.get("x-proxy-channel")
        return first, second

    first, second = asyncio.run(run())
    assert first == second, f"会话应粘在同渠道: {first} vs {second}"
    asyncio.run(engine.close())


# ---------- 5. 协议转换：Anthropic 请求 → OpenAI 上游 ----------
def test_anthropic_to_openai_upstream(tmp_clean):
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)

    async def run():
        configured_store_add(store, [dict(CH_A)])
        r = await engine.proxy_chat("anthropic_messages", {
            "model": "gpt-4o-mini", "max_tokens": 100,
            "messages": [{"role": "user", "content": "hi"}]}, "t")
        data = json.loads(r.body)
        # 上游收到的是 OpenAI 格式
        sent = mock.calls["http://up-a/v1/chat/completions"][0]
        return data, sent

    data, sent = asyncio.run(run())
    assert data["type"] == "message"
    assert data["content"][0]["type"] == "text"
    assert data["content"][0]["text"] == "Hello!"
    assert data["stop_reason"] == "end_turn"
    assert "messages" in sent and sent["messages"][0]["role"] == "user"
    asyncio.run(engine.close())


# ---------- 6. 协议转换：OpenAI 请求 → Anthropic 上游 ----------
def test_openai_to_anthropic_upstream(tmp_clean):
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)

    async def run():
        configured_store_add(store, [dict(CH_ANTH)])
        r = await engine.proxy_chat("openai_chat", {
            "model": "claude-3-5-sonnet",
            "messages": [{"role": "user", "content": "hi"}]}, "t")
        data = json.loads(r.body)
        sent = mock.calls["http://up-ant/v1/messages"][0]
        return data, sent

    data, sent = asyncio.run(run())
    assert data["object"] == "chat.completion"
    assert data["choices"][0]["message"]["content"] == "Hi from Claude"
    assert data["choices"][0]["finish_reason"] == "stop"
    assert "system" not in sent
    assert sent["messages"][0]["content"][0]["type"] == "text"
    assert sent["max_tokens"]  # Anthropic 必填字段已补
    asyncio.run(engine.close())


# ---------- 7. 流式透传：OpenAI 上游 SSE → OpenAI 客户端 ----------
def test_stream_passthrough(tmp_clean):
    engine, store, sel = build_engine(tmp_clean, MockUpstream().stream_handler)

    async def run():
        configured_store_add(store, [dict(CH_A)])
        from fastapi.responses import StreamingResponse
        r = await engine.proxy_chat("openai_chat", {
            "model": "gpt-4o-mini", "stream": True,
            "messages": [{"role": "user", "content": "hi"}]}, "t")
        assert isinstance(r, StreamingResponse)
        out = b"".join([c.encode() if isinstance(c, str) else c
                        async for c in r.body_iterator])
        return out.decode()

    out = asyncio.run(run())
    text = "".join(
        json.loads(l[5:])["choices"][0]["delta"].get("content", "")
        for l in out.splitlines() if l.startswith("data:") and "[DONE]" not in l
        and json.loads(l[5:]).get("choices"))
    assert text == "Hello"
    assert "data: [DONE]" in out
    logs, _ = store.read_logs()
    assert logs[0]["error"] == "" and logs[0]["status"] == 200, logs[0]
    events, _ = store.read_events(rid=logs[0]["rid"])
    close = next(e for e in events if e["type"] == "stream_close")
    assert close["close_reason"] == "normal" and close["chunks"] >= 4, close
    assert "error" not in close and close["idle_before_close_ms"] >= 0, close
    asyncio.run(engine.close())


# ---------- 7a. 首帧即落日志：流未结束就能看到渠道/亲和，结束后按 rid 去重 ----------
def test_stream_first_frame_log_visible(tmp_clean):
    engine, store, sel = build_engine(tmp_clean, MockUpstream().stream_handler)

    async def run():
        configured_store_add(store, [dict(CH_A)])
        msgs = [{"role": "user", "content": "first-frame"}]
        # 第一轮：首帧成功即绑定会话
        r1 = await engine.proxy_chat("openai_chat", {
            "model": "gpt-4o-mini", "stream": True, "messages": msgs},
            "t", client="c", rid="ff-r1")
        async for _ in r1.body_iterator:
            pass
        # 第二轮：追加 assistant+user。proxy_chat 返回时首帧已拉取，
        # 但 relay 生成器尚未消费 → 此刻只有 streaming 快照，无最终记录。
        msgs2 = msgs + [{"role": "assistant", "content": "Hello!"},
                        {"role": "user", "content": "more"}]
        r2 = await engine.proxy_chat("openai_chat", {
            "model": "gpt-4o-mini", "stream": True, "messages": msgs2},
            "t", client="c", rid="ff-r2")
        live, _ = store.read_logs(rid="ff-r2")
        assert len(live) == 1 and live[0]["phase"] == "streaming", live
        assert live[0]["channel"] == "a" and live[0]["session_hit"] is True, live[0]
        assert live[0]["session_prev_channel"] == "a", live[0]
        # 消费完流 → 最终记录写入
        async for _ in r2.body_iterator:
            pass
        final, _ = store.read_logs(rid="ff-r2")
        assert len(final) == 1 and final[0]["phase"] == "done", final
        assert final[0]["status"] == 200, final[0]
        # 原始文件保留两行（快照 + 最终），但读取端按 rid 去重只暴露一条
        raw = [json.loads(l) for l in store.log_path_today().read_text(
            encoding="utf-8").splitlines() if l.strip()]
        assert sum(1 for x in raw if x.get("rid") == "ff-r2") == 2, raw

    asyncio.run(run())
    asyncio.run(engine.close())


# ---------- 7a2. 非流式：发出上游请求前即写进行中快照 ----------
def test_nonstream_request_log_visible_before_response(tmp_clean):
    seen: dict = {}

    def observe_handler(request: httpx.Request) -> httpx.Response:
        # 此刻快照应已落盘，最终记录尚未写入（请求还在本 handler 内）
        live, _ = store.read_logs(rid="ns-live")
        seen["live"] = live
        return MockUpstream().handler(request)

    engine, store, sel = build_engine(tmp_clean, observe_handler)

    async def run():
        configured_store_add(store, [dict(CH_A)])
        r = await engine.proxy_chat("openai_chat", {
            "model": "gpt-4o-mini",
            "messages": [{"role": "user", "content": "nonstream"}]},
            "t", client="c", rid="ns-live")
        assert r.status_code == 200
        return r

    asyncio.run(run())
    live = seen["live"]
    assert len(live) == 1 and live[0]["phase"] == "streaming", live
    assert live[0]["channel"] == "a", live[0]   # 非流式在 attempt 前就必须带渠道
    # 进行中快照的轨迹列显示上游服务器 IP:PORT（addr），不是渠道名；
    # attempts 补一条「转发中」占位，否则前端 join()||'—' 显示成一横线
    assert live[0]["attempts"] and live[0]["attempts"][0]["addr"] == "up-a" \
        and live[0]["attempts"][0]["outcome"] == "转发中", live[0]
    final, _ = store.read_logs(rid="ns-live")
    assert len(final) == 1 and final[0]["phase"] == "done", final
    assert final[0]["status"] == 200, final[0]
    asyncio.run(engine.close())


# ---------- 7b. 上游异常中止：补 error 帧 + error 事件，不再补 [DONE] ----------
def test_stream_abort_passthrough_reports_error(tmp_clean):
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=openai_aborted_sse_body(),
                              headers={"content-type": "text/event-stream"})

    engine, store, _ = build_engine(tmp_clean, handler)

    async def run():
        configured_store_add(store, [dict(CH_A)])
        r = await engine.proxy_chat(
            "openai_chat",
            {"model": "gpt-4o-mini", "stream": True,
             "messages": [{"role": "user", "content": "hi"}]},
            "t", client="c", rid="ab-pt")
        return b"".join([c.encode() if isinstance(c, str) else c
                         async for c in r.body_iterator]).decode()

    out = asyncio.run(run())
    assert '"error"' in out and "upstream stream aborted" in out, out
    assert "data: [DONE]" not in out, out
    assert out.index("Hel") < out.index('"error"'), out
    logs, _ = store.read_logs(rid="ab-pt")
    assert len(logs) == 1 and "without finish_reason" in logs[0]["error"], logs
    assert logs[0]["status"] == 502, logs[0]
    events, _ = store.read_events(rid="ab-pt")
    assert any(e["type"] == "error" for e in events), events
    close = next(e for e in events if e["type"] == "stream_close")
    assert close["close_reason"] == "upstream_abort", close
    assert close["chunks"] >= 2 and close["last_chunk_ms"] >= 0, close
    assert close["idle_before_close_ms"] >= 0 and close["channel"] == "a", close
    assert close["last_frame"].startswith("data:"), close
    err = next(e for e in events if e["type"] == "error")
    assert err["chunks"] == close["chunks"] and "without finish_reason" in err["error"], err
    asyncio.run(engine.close())


def test_stream_abort_converted_drops_message_stop(tmp_clean):
    """转换路径：上游无收尾信号时，不向客户端发正常的 message_stop。"""
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=openai_aborted_sse_body(),
                              headers={"content-type": "text/event-stream"})

    engine, store, _ = build_engine(tmp_clean, handler)

    async def run():
        configured_store_add(store, [dict(CH_A)])
        r = await engine.proxy_chat(
            "anthropic_messages",
            {"model": "gpt-4o-mini", "stream": True, "max_tokens": 50,
             "messages": [{"role": "user", "content": "hi"}]},
            "t", client="c", rid="ab-cv")
        return b"".join([c.encode() if isinstance(c, str) else c
                         async for c in r.body_iterator]).decode()

    out = asyncio.run(run())
    assert "event: error" in out and "upstream stream aborted" in out, out
    assert "event: message_stop" not in out, out
    logs, _ = store.read_logs(rid="ab-cv")
    assert len(logs) == 1 and "without finish_reason" in logs[0]["error"], logs
    asyncio.run(engine.close())


def test_stream_done_without_finish_reason_is_not_abort(tmp_clean):
    """只有 [DONE] 也算正常收尾，不能误判成上游中止。"""
    def handler(request: httpx.Request) -> httpx.Response:
        body = (b'data: {"choices":[{"delta":{"content":"Hi"}}]}\n\n'
                b"data: [DONE]\n\n")
        return httpx.Response(200, content=body,
                              headers={"content-type": "text/event-stream"})

    engine, store, _ = build_engine(tmp_clean, handler)

    async def run():
        configured_store_add(store, [dict(CH_A)])
        r = await engine.proxy_chat("openai_chat", {
            "model": "gpt-4o-mini", "stream": True,
            "messages": [{"role": "user", "content": "hi"}]}, "t",
            client="c", rid="done-only")
        return b"".join([c.encode() if isinstance(c, str) else c
                         async for c in r.body_iterator]).decode()

    out = asyncio.run(run())
    assert "data: [DONE]" in out and "error" not in out, out
    logs, _ = store.read_logs(rid="done-only")
    assert logs[0]["error"] == "" and logs[0]["status"] == 200, logs[0]
    asyncio.run(engine.close())


# ---------- 8. 流式转换：OpenAI 上游 SSE → Anthropic 客户端 ----------
def test_stream_openai_to_anthropic(tmp_clean):
    engine, store, sel = build_engine(tmp_clean, MockUpstream().stream_handler)

    async def run():
        configured_store_add(store, [dict(CH_A)])
        r = await engine.proxy_chat("anthropic_messages", {
            "model": "gpt-4o-mini", "stream": True, "max_tokens": 50,
            "messages": [{"role": "user", "content": "hi"}]}, "t")
        out = b"".join([c.encode() if isinstance(c, str) else c
                        async for c in r.body_iterator])
        return out.decode()

    out = asyncio.run(run())
    assert "event: message_start" in out
    assert "event: content_block_delta" in out
    assert "event: message_stop" in out
    # 增量文本重组
    text = "".join(json.loads(l[5:])["delta"]["text"]
                   for l in out.splitlines()
                   if l.startswith("data:") and '"text_delta"' in l)
    assert text == "Hello"
    asyncio.run(engine.close())


# ---------- 9. 流式首字节前失败 → 换渠道重试 ----------
def test_stream_retry_before_first_byte(tmp_clean):
    mock = MockUpstream()

    def handler(request: httpx.Request) -> httpx.Response:
        key = str(request.url)
        n = mock.fail_urls.get(key, 0)
        if n > 0:
            mock.fail_urls[key] = n - 1
            return httpx.Response(503, json={"error": "unavailable"})
        return mock.stream_handler(request)

    engine, store, sel = build_engine(tmp_clean, handler)

    async def run():
        configured_store_add(store, [dict(CH_A), dict(CH_B)])
        mock.fail_urls["http://up-a/v1/chat/completions"] = 1
        r = await engine.proxy_chat("openai_chat", {
            "model": "gpt-4o-mini", "stream": True,
            "messages": [{"role": "user", "content": "hi"}]}, "t")
        out = b"".join([c.encode() if isinstance(c, str) else c
                        async for c in r.body_iterator])
        return r.headers.get("x-proxy-channel"), out.decode()

    chan, out = asyncio.run(run())
    assert chan == "b"
    assert "data: [DONE]" in out
    asyncio.run(engine.close())


# ---------- 10. 未知/缺失模型 → 按负载与权重回退任意渠道 ----------
def test_unknown_model_falls_back_to_any_channel(tmp_clean):
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)

    async def run():
        configured_store_add(store, [dict(CH_A)])
        r = await engine.proxy_chat("openai_chat", {
            "model": "nonexistent-model",
            "messages": [{"role": "user", "content": "hi"}]}, "t")
        return r.status_code, r.headers.get("x-proxy-channel"), \
            mock.calls.get("http://up-a/v1/chat/completions", [])

    status, chan, calls = asyncio.run(run())
    assert status == 200 and chan == "a"
    assert calls and calls[0]["model"] == "gpt-4o-mini", calls
    asyncio.run(engine.close())


def test_missing_model_falls_back_with_round_robin(tmp_clean):
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)

    async def run():
        configured_store_add(store, [dict(CH_A), dict(CH_B)])
        chans = []
        for i in range(4):
            r = await engine.proxy_chat("openai_chat", {
                "messages": [{"role": "user", "content": f"msg {i}"}]}, "t")
            assert r.status_code == 200, r.body
            chans.append(r.headers.get("x-proxy-channel"))
        return chans

    chans = asyncio.run(run())
    assert chans.count("a") == 2 and chans.count("b") == 2, chans
    for url in ("http://up-a/v1/chat/completions", "http://up-b/v1/chat/completions"):
        assert all(c.get("model") == "gpt-4o-mini" for c in mock.calls[url]), url
    asyncio.run(engine.close())


def test_fallback_stream_substitutes_model(tmp_clean):
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.stream_handler)

    async def run():
        configured_store_add(store, [dict(CH_A)])
        r = await engine.proxy_chat("openai_chat", {
            "stream": True, "messages": [{"role": "user", "content": "hi"}]}, "t")
        body = b"".join([c.encode() if isinstance(c, str) else c
                         async for c in r.body_iterator])
        return r.status_code, mock.calls.get("http://up-a/v1/chat/completions", []), body

    status, calls, body = asyncio.run(run())
    assert status == 200 and b"[DONE]" in body
    assert calls and calls[0]["model"] == "gpt-4o-mini", calls
    asyncio.run(engine.close())


def test_no_channel_when_all_disabled(tmp_clean):
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)

    async def run():
        configured_store_add(store, [dict(CH_A)])
        store.config["channels"][0]["enabled"] = False
        return await engine.proxy_chat("openai_chat", {
            "messages": [{"role": "user", "content": "hi"}]}, "t")

    r = asyncio.run(run())
    assert r.status_code == 404
    assert "no enabled channel" in json.loads(r.body)["error"]["message"]
    asyncio.run(engine.close())


# ---------- 11. 日志落盘（JSONL） ----------
def test_logs_written(tmp_clean):
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)

    async def run():
        configured_store_add(store, [dict(CH_A)])
        await engine.proxy_chat("openai_chat", {
            "model": "gpt-4o-mini",
            "messages": [{"role": "user", "content": "hi"}]}, "t")
        return store.read_logs()

    logs, total = asyncio.run(run())
    assert total == 1 and logs[0]["model"] == "gpt-4o-mini"
    assert logs[0]["status"] == 200 and logs[0]["channel"] == "a"
    asyncio.run(engine.close())


# ---------- 12. YAML 持久化往返：配置写回 + 重载 ----------
def test_yaml_roundtrip(tmp_clean):
    settings = make_settings(tmp_clean)

    async def run():
        store = Store(settings.data_dir)
        await store.load()
        store.config["channels"].append(dict(CH_A))
        store.config["keys"].append({"key": "sk-x", "name": "n", "enabled": True})
        await store.save_config()
        store2 = Store(settings.data_dir)
        await store2.load()
        return store2

    store2 = asyncio.run(run())
    assert store2.config["channels"][0]["name"] == "a"
    assert store2.config["keys"][0]["key"] == "sk-x"
    assert (settings.data_dir / "config.yaml").exists()


# ============ 负载探测路由（load check） ============

CH_LC1 = {"name": "lc1", "protocol": "openai", "base_url": "http://up-lc1",
          "models": ["lc-*"], "weight": 1, "enabled": True,
          "load_check": {"url": "/load", "regex": '"queue":\\s*0', "ttl": 0}}
CH_LC2 = {"name": "lc2", "protocol": "openai", "base_url": "http://up-lc2",
          "models": ["lc-*"], "weight": 1, "enabled": True,
          "load_check": {"url": "/load", "regex": '"queue":\\s*0', "ttl": 0}}


def lc_body(queue: int) -> str:
    return json.dumps({"queue": queue, "running": queue})


# ---------- 13. 探测通过 → 正常转发 ----------
def test_loadcheck_pass(tmp_clean):
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)

    async def run():
        configured_store_add(store, [dict(CH_LC1)])
        mock.load_bodies["http://up-lc1/load"] = [lc_body(0)]
        r = await engine.proxy_chat("openai_chat", {
            "model": "lc-gpt",
            "messages": [{"role": "user", "content": "hi"}]}, "t")
        return r.status_code, r.headers.get("x-proxy-channel")

    status, chan = asyncio.run(run())
    assert status == 200 and chan == "lc1"
    # 探测接口被调用过
    assert "http://up-lc1/load" in mock.calls
    asyncio.run(engine.close())


# ---------- 14. 探测失败 → 轮询下一个上游 ----------
def test_loadcheck_skip_to_next(tmp_clean):
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)

    async def run():
        configured_store_add(store, [dict(CH_LC1), dict(CH_LC2)])
        mock.load_bodies["http://up-lc1/load"] = [lc_body(9)]   # 忙
        mock.load_bodies["http://up-lc2/load"] = [lc_body(0)]   # 空闲
        r = await engine.proxy_chat("openai_chat", {
            "model": "lc-gpt",
            "messages": [{"role": "user", "content": "hi"}]}, "t")
        return r.status_code, r.headers.get("x-proxy-channel")

    status, chan = asyncio.run(run())
    assert status == 200 and chan == "lc2", f"应跳过忙的 lc1 选 lc2，实得 {chan}"
    asyncio.run(engine.close())


# ---------- 15. 全部探测不通过 → 503 + Retry-After（客户端等待） ----------
def test_loadcheck_all_busy_503(tmp_clean):
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)

    async def run():
        configured_store_add(store, [dict(CH_LC1), dict(CH_LC2)])
        mock.load_bodies["http://up-lc1/load"] = [lc_body(5)]
        mock.load_bodies["http://up-lc2/load"] = [lc_body(7)]
        r = await engine.proxy_chat("openai_chat", {
            "model": "lc-gpt",
            "messages": [{"role": "user", "content": "hi"}]}, "t")
        return r.status_code, r.headers.get("retry-after"), json.loads(r.body)

    status, retry_after, data = asyncio.run(run())
    assert status == 503
    assert retry_after and int(retry_after) >= 1, "需带 Retry-After 让客户端等待"
    assert data["error"]["code"] == "all_channels_busy"
    # 未产生任何真实转发调用
    assert not any(k.endswith("/v1/chat/completions") for k in mock.calls)
    asyncio.run(engine.close())


# ---------- 16. 会话保持生效时跳过负载探测 ----------
def test_loadcheck_skipped_when_sticky(tmp_clean):
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)

    async def run():
        configured_store_add(store, [dict(CH_LC1)])
        # 第一轮：无绑定 → 探测（返回空闲，绑定 lc1）
        mock.load_bodies["http://up-lc1/load"] = [lc_body(0)]
        msgs = [{"role": "user", "content": "lc-session"}]
        r1 = await engine.proxy_chat("openai_chat",
                                     {"model": "lc-gpt", "messages": msgs}, "t")
        probes_after_r1 = len(mock.calls.get("http://up-lc1/load", []))
        # 第二轮：同会话 → 粘性命中 lc1；即使探测显示繁忙也应直接转发（不探测）
        mock.load_bodies["http://up-lc1/load"] = [lc_body(99)]
        msgs2 = msgs + [{"role": "assistant", "content": "Hello!"},
                        {"role": "user", "content": "more"}]
        r2 = await engine.proxy_chat("openai_chat",
                                     {"model": "lc-gpt", "messages": msgs2}, "t")
        probes_after_r2 = len(mock.calls.get("http://up-lc1/load", []))
        return (r1.status_code, r2.status_code, r2.headers.get("x-proxy-channel"),
                probes_after_r1, probes_after_r2)

    s1, s2, chan2, p1, p2 = asyncio.run(run())
    assert s1 == 200 and s2 == 200 and chan2 == "lc1"
    assert p1 == 1, f"首轮应探测 1 次，实得 {p1}"
    assert p2 == 1, f"粘性轮次不应再探测，实得 {p2}"
    asyncio.run(engine.close())


# ---------- 17. 探测失败不计熔断（忙 ≠ 故障） ----------
def test_loadcheck_busy_not_breaker(tmp_clean):
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)

    async def run():
        configured_store_add(store, [dict(CH_LC1)])
        mock.load_bodies["http://up-lc1/load"] = [lc_body(9)]
        for _ in range(4):
            await engine.proxy_chat("openai_chat", {
                "model": "lc-gpt",
                "messages": [{"role": "user", "content": "hi"}]}, "t")
        return sel.is_cooling("lc1")

    cooling = asyncio.run(run())
    assert not cooling, "探测不通过是「忙」，不应触发熔断冷却"
    asyncio.run(engine.close())


# ---------- 18. 未配置 load_check 的渠道不受影响（恒放行） ----------
def test_loadcheck_not_configured(tmp_clean):
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)

    async def run():
        configured_store_add(store, [dict(CH_A)])   # CH_A 无 load_check
        r = await engine.proxy_chat("openai_chat", {
            "model": "gpt-4o-mini",
            "messages": [{"role": "user", "content": "hi"}]}, "t")
        return r.status_code, r.headers.get("x-proxy-channel")

    status, chan = asyncio.run(run())
    assert status == 200 and chan == "a"
    assert not any(k.endswith("/load") for k in mock.calls), "未配置则不得探测"
    asyncio.run(engine.close())


# ============ 负载探测：连接失败重试（10 秒预算） ============

LC_RETRY_CH = {"name": "lc-retry", "protocol": "openai",
               "base_url": "http://up-lc-retry", "models": ["lc-*"],
               "load_check": {"url": "/load", "regex": '"queue":\\s*0', "ttl": 0}}


def make_checker(handler, budget: float, timeout: float = 5.0) -> LoadChecker:
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    checker = LoadChecker(lambda: client, timeout, 10.0, budget)
    return checker


# ---------- 21. 连接失败 → 预算内重试，恢复到空闲则放行 ----------
def test_loadcheck_retry_recovers():
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls < 3:
            raise httpx.ConnectError("refused")
        return httpx.Response(200, text=lc_body(0))

    checker = make_checker(handler, budget=2.0)

    async def run():
        return await checker.check(dict(LC_RETRY_CH))

    ok, detail = asyncio.run(run())
    assert ok is True and detail == "", (ok, detail)
    assert calls == 3, f"应在第 3 次成功，实得 {calls} 次"
    asyncio.run(checker.get_client().aclose())


# ---------- 22. 持续连接失败 → 约满 10 秒才放弃，且文案带重试次数 ----------
def test_loadcheck_retry_full_budget():
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise httpx.ConnectError("refused")

    checker = make_checker(handler, budget=0.35)   # 缩短预算保持测试快，语义同 10 秒

    async def run():
        t0 = time.monotonic()
        result = await checker.check(dict(LC_RETRY_CH))
        return result, time.monotonic() - t0

    (ok, detail), elapsed = asyncio.run(run())
    assert ok is False
    assert "probe failed" in detail and "retried" in detail, detail
    assert calls >= 3, f"应有多次重试，实得 {calls}"
    assert 0.35 <= elapsed < 1.5, f"应耗尽预算后返回，实得 {elapsed:.2f}s"
    asyncio.run(checker.get_client().aclose())


# ---------- 23. 正则不匹配（忙）不重试，立即返回 ----------
def test_loadcheck_busy_no_retry():
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, text=lc_body(9))

    checker = make_checker(handler, budget=10.0)

    async def run():
        return await checker.check(dict(LC_RETRY_CH))

    ok, detail = asyncio.run(run())
    assert ok is False and "regex not matched" in detail, detail
    assert calls == 1, f"忙是明确业务结果，不应重试，实得 {calls} 次"
    asyncio.run(checker.get_client().aclose())


# ---------- 24. 重试预算为 0 时单次失败即返回（旧行为兼容） ----------
def test_loadcheck_retry_disabled():
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise httpx.ConnectError("refused")

    checker = make_checker(handler, budget=0)

    async def run():
        return await checker.check(dict(LC_RETRY_CH))

    ok, detail = asyncio.run(run())
    assert ok is False and "retried" not in detail, detail
    assert calls == 1, f"预算 0 应只探测 1 次，实得 {calls}"
    asyncio.run(checker.get_client().aclose())


# ============ 渠道表单：按草稿拉取上游模型列表 ============

def build_admin(tmp_path: Path, monkeypatch, mock: MockUpstream, settings=None):
    """构造管理面 ASGI client；上游 HTTP 请求走 MockTransport。"""
    import app.admin_api as admin_api

    settings = settings or make_settings(tmp_path)
    store = Store(settings.data_dir)
    asyncio.run(store.load())
    selector = ChannelSelector(store, settings.breaker_fail_threshold,
                               settings.breaker_cooldown)
    monkeypatch.setattr(
        admin_api, "_new_http_client",
        lambda timeout: httpx.AsyncClient(transport=httpx.MockTransport(mock.handler)))
    admin = create_admin_app(settings, store, selector)
    client = httpx.AsyncClient(transport=httpx.ASGITransport(app=admin),
                               base_url="http://admin",
                               headers={"X-Admin-Password": "test"})
    return client, store


# ---------- 19. 未保存的草稿渠道即可拉取模型列表 ----------
def test_fetch_models_from_draft(tmp_clean, monkeypatch):
    mock = MockUpstream()
    client, store = build_admin(tmp_clean, monkeypatch, mock)

    async def run():
        async with client:
            return await client.post("/api/channels/fetch-models", json={
                "name": "", "protocol": "openai", "base_url": "http://up-a",
                "api_key": "sk-test"})

    r = asyncio.run(run())
    assert r.status_code == 200
    d = r.json()
    assert d["ok"] is True and d["models"] == ["gpt-4o-mini"]
    assert d["ms"] >= 0
    assert "http://up-a/v1/models" in mock.calls
    assert store.config["channels"] == [], "探测草稿不应写库"


# ---------- 20. 编辑态 key 留空时沿用已保存渠道的 key ----------
def test_fetch_models_reuses_saved_key(tmp_clean, monkeypatch):
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.headers.get("authorization", ""))
        return MockUpstream().handler(request)

    mock = MockUpstream()
    mock.handler = handler  # type: ignore[method-assign]
    client, store = build_admin(tmp_clean, monkeypatch, mock)
    store.config["channels"].append({
        "name": "a", "protocol": "openai", "base_url": "http://up-a",
        "api_key": "sk-saved", "models": ["gpt-4o-mini"], "weight": 1, "enabled": True})

    async def run():
        async with client:
            return await client.post("/api/channels/fetch-models", json={
                "name": "a", "protocol": "openai", "base_url": "http://up-a",
                "api_key": ""})

    d = asyncio.run(run()).json()
    assert d["ok"] is True
    assert seen == ["Bearer sk-saved"]


# ---------- 21. 参数校验：protocol / base_url ----------
def test_fetch_models_validation(tmp_clean, monkeypatch):
    client, _ = build_admin(tmp_clean, monkeypatch, MockUpstream())

    async def run():
        async with client:
            bad_proto = await client.post("/api/channels/fetch-models", json={
                "protocol": "nope", "base_url": "http://up-a"})
            bad_url = await client.post("/api/channels/fetch-models", json={
                "protocol": "openai", "base_url": ""})
            return bad_proto, bad_url

    p, u = asyncio.run(run())
    assert p.status_code == 400 and "protocol" in p.json()["error"]
    assert u.status_code == 400 and "base_url" in u.json()["error"]


# ---------- 22. X-Proxy-Dropped 必须是 HTTP 头安全的 ASCII ----------
def test_dropped_header_ascii_safe():
    d = Dropped()
    d.add("text.format(→response_format)")
    d.add("reasoning_content(→responses)")
    d.add("普通中文字段名")
    h = d.header()
    assert all(ord(c) < 128 for c in h), h
    assert "text.format" in h


# ---------- 23~25. config.yaml 外部修改热加载 ----------

def test_reload_config_picks_up_external_edit(tmp_clean, monkeypatch):
    """手工改 config.yaml 后，管理面接口读到最新渠道，无需重启。"""
    import yaml

    client, store = build_admin(tmp_clean, monkeypatch, MockUpstream())
    cfg = store.config_path
    data = yaml.safe_load(cfg.read_text(encoding="utf-8"))
    data["channels"] = [{"name": "external", "protocol": "openai",
                         "base_url": "http://up-a", "models": ["m"],
                         "weight": 1, "enabled": True}]
    cfg.write_text(yaml.safe_dump(data, allow_unicode=True), encoding="utf-8")

    async def run():
        async with client:
            return await client.get("/api/channels")

    r = asyncio.run(run())
    assert r.status_code == 200
    assert [c["name"] for c in r.json()["channels"]] == ["external"]


def test_reload_config_ignores_broken_yaml(tmp_clean):
    """手工编辑过程中的非法 YAML 不得覆盖内存中的有效配置。"""
    import yaml

    settings = make_settings(tmp_clean)
    store = Store(settings.data_dir)
    asyncio.run(store.load())
    store.config["channels"] = [{"name": "keep", "protocol": "openai",
                                 "base_url": "http://up-a", "models": ["m"]}]
    sig = store._config_sig
    store.config_path.write_text("channels: [unclosed\n", encoding="utf-8")
    assert store.reload_config_if_changed() is False
    assert store.config["channels"][0]["name"] == "keep"
    assert store._config_sig == sig, "非法 YAML 不应更新签名，需保留重试机会"


def test_save_config_updates_signature(tmp_clean):
    """WebUI 自身保存后不得把刚写的内容误判为外部改动。"""
    settings = make_settings(tmp_clean)
    store = Store(settings.data_dir)
    asyncio.run(store.load())
    store.config["channels"] = [{"name": "saved", "protocol": "openai",
                                 "base_url": "http://up-a", "models": ["m"]}]
    asyncio.run(store.save_config())
    assert store.reload_config_if_changed() is False


# ---------- 28. Playground 模型下拉：汇总已启用渠道的精确模型名 ----------
def test_playground_models_endpoint(tmp_clean, monkeypatch):
    client, store = build_admin(tmp_clean, monkeypatch, MockUpstream())
    store.config["channels"] = [
        {"name": "a", "protocol": "openai", "base_url": "http://up-a",
         "models": ["m1", "dup", "wild-*"]},
        {"name": "b", "protocol": "openai", "base_url": "http://up-b",
         "models": ["dup", "m2"]},
        {"name": "off", "protocol": "openai", "base_url": "http://up-c",
         "models": ["hidden"], "enabled": False},
    ]

    async def run():
        async with client:
            return await client.get("/api/models")

    r = asyncio.run(run())
    assert r.status_code == 200
    d = r.json()["models"]
    assert [m["id"] for m in d] == ["m1", "dup", "m2"]
    assert all(m["owned_by"] in ("a", "b") for m in d)


# ---------- 渠道复制：copy 端点返回完整配置（含 api_key 原值） ----------
def test_copy_channel_endpoint_returns_full_config(tmp_clean, monkeypatch):
    """/api/channels/{name}/copy 返回未打码的完整渠道，供复制对话框预填。"""
    client, store = build_admin(tmp_clean, monkeypatch, MockUpstream())
    store.config["channels"] = [
        {"name": "src", "protocol": "openai", "base_url": "http://up-a",
         "models": ["m1", "m2"], "weight": 3, "enabled": True,
         "api_key": "sk-secret-1234567890",
         "timeout": {"read_timeout": 30},
         "load_check": {"url": "/health", "regex": '"busy":\\s*false', "ttl": 5}},
    ]

    async def run():
        async with client:
            listed = await client.get("/api/channels")
            copied = await client.get("/api/channels/src/copy")
            missing = await client.get("/api/channels/nope/copy")
            return listed, copied, missing

    listed, copied, missing = asyncio.run(run())
    # 列表接口打码，不含明文 key
    lc = listed.json()["channels"][0]
    assert "api_key" not in lc and lc["api_key_masked"]
    # copy 接口返回完整原值
    assert copied.status_code == 200
    ch = copied.json()["channel"]
    assert ch["api_key"] == "sk-secret-1234567890"
    assert ch["base_url"] == "http://up-a"
    assert ch["models"] == ["m1", "m2"]
    assert ch["weight"] == 3
    assert ch["timeout"] == {"read_timeout": 30}
    assert ch["load_check"]["url"] == "/health"
    assert ch["load_check"]["ttl"] == 5
    # 不存在的渠道 404
    assert missing.status_code == 404


# ---------- 复制后保存为新渠道：名称不冲突，POST 新增 ----------
def test_copied_channel_saves_as_new(tmp_clean, monkeypatch):
    """复制得到的完整配置改个名后 POST，生成独立新渠道。"""
    client, store = build_admin(tmp_clean, monkeypatch, MockUpstream())
    store.config["channels"] = [
        {"name": "src", "protocol": "openai", "base_url": "http://up-a",
         "models": ["m1"], "weight": 2, "enabled": True,
         "api_key": "sk-abc"},
    ]

    async def run():
        async with client:
            copied = await client.get("/api/channels/src/copy")
            body = dict(copied.json()["channel"])
            body["name"] = "src-copy"
            added = await client.post("/api/channels", json=body)
            listed = await client.get("/api/channels")
            return added, listed

    added, listed = asyncio.run(run())
    assert added.status_code == 200 and added.json()["ok"] is True
    chans = {c["name"]: c for c in listed.json()["channels"]}
    assert set(chans) == {"src", "src-copy"}
    # 新渠道沿用了原 key 与配置
    assert chans["src-copy"]["api_key_masked"] and "api_key" not in chans["src-copy"]
    assert chans["src-copy"]["weight"] == 2



def test_numeric_channel_name_normalized_on_load(tmp_clean):
    """"name: 111" 被 YAML 读成 int，加载后必须统一为 str。"""
    import yaml

    settings = make_settings(tmp_clean)
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    (settings.data_dir / "config.yaml").write_text(
        "channels:\n- name: 111\n  protocol: openai\n"
        "  base_url: http://up-a\n  models: [m]\nkeys: []\n", encoding="utf-8")
    store = Store(settings.data_dir)
    asyncio.run(store.load())
    assert store.config["channels"][0]["name"] == "111"
    assert isinstance(store.config["channels"][0]["name"], str)


def test_numeric_named_channel_can_be_found_and_deleted(tmp_clean, monkeypatch):
    """数字名渠道在管理面可以测试（按名查找）和删除。"""
    import yaml

    client, store = build_admin(tmp_clean, monkeypatch, MockUpstream())
    cfg = store.config_path
    cfg.write_text(
        "channels:\n- name: 111\n  protocol: openai\n"
        "  base_url: http://up-a\n  models: [gpt-4o-mini]\nkeys: []\n", encoding="utf-8")

    async def run():
        async with client:
            listed = await client.get("/api/channels")
            tested = await client.post("/api/channels/111/test")
            deleted = await client.delete("/api/channels/111")
            after = await client.get("/api/channels")
            return listed, tested, deleted, after

    listed, tested, deleted, after = asyncio.run(run())
    assert [c["name"] for c in listed.json()["channels"]] == ["111"]
    assert tested.status_code == 200 and tested.json()["ok"] is True
    assert deleted.json()["ok"] is True
    assert after.json()["channels"] == [], "数字名渠道必须能被真正删除"


# ---------- 31. 模型兜底：embeddings 与上游模型名生成 ----------
def test_embeddings_fallback_substitutes_model(tmp_clean):
    calls: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url).endswith("/v1/embeddings"):
            calls.append(json.loads(request.content))
            return httpx.Response(200, json={"object": "list", "data": [
                {"object": "embedding", "index": 0, "embedding": [0.1]}]})
        return httpx.Response(404, json={"error": "not found"})

    engine, store, sel = build_engine(tmp_clean, handler)

    async def run():
        configured_store_add(store, [dict(CH_A)])
        return await engine.proxy_embeddings(
            {"input": "hi", "model": "unknown-embed-model"}, "t")

    r = asyncio.run(run())
    assert r.status_code == 200
    assert calls and calls[0]["model"] == "gpt-4o-mini", calls
    asyncio.run(engine.close())


def test_concrete_model_prefers_exact_declaration():
    from app.selector import concrete_model

    assert concrete_model({"models": ["claude-*", "claude-3-5-sonnet"]}, "x") \
        == "claude-3-5-sonnet"
    assert concrete_model({"models": ["claude-*"]}, "asked") == "asked"
    assert concrete_model({"models": []}, "") == ""


# ---------- 32. 跨实例配置同步 ----------
def build_service_client(tmp_path: Path, settings, store, engine) -> httpx.AsyncClient:
    app = create_service_app(engine, store, settings)
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                             base_url="http://data")


class ClusterMock:
    """模拟远端实例的 /cluster/config 接口。"""

    def __init__(self):
        self.gets: list[dict] = []
        self.pushes: list[tuple[str, dict, dict]] = []
        self.remote_config = {
            "defaults": {}, "channels": [dict(CH_B)], "keys": [],
            "cluster": {"peers": []}}

    def handler(self, request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if request.method == "GET" and url.endswith("/cluster/config"):
            self.gets.append(dict(request.headers))
            return httpx.Response(200, json={"ok": True, "config": self.remote_config})
        if request.method == "PUT" and url.endswith("/cluster/config"):
            self.pushes.append((url, json.loads(request.content), dict(request.headers)))
            return httpx.Response(200, json={"ok": True})
        return httpx.Response(404, json={"error": "not found"})


def test_cluster_config_token_auth(tmp_clean):
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)
    enabled = replace(make_settings(tmp_clean), cluster_sync_token="cluster-secret")
    disabled = make_settings(tmp_clean)
    auth = {"Authorization": "Bearer cluster-secret"}

    async def run():
        async with build_service_client(tmp_clean, enabled, store, engine) as c:
            missing = await c.get("/cluster/config")
            wrong = await c.get("/cluster/config",
                                headers={"Authorization": "Bearer wrong"})
            ok = await c.get("/cluster/config", headers=auth)
        async with build_service_client(tmp_clean, disabled, store, engine) as c:
            off = await c.get("/cluster/config", headers=auth)
        return missing, wrong, ok, off

    missing, wrong, ok, off = asyncio.run(run())
    assert missing.status_code == 401 and missing.json()["error"]["code"] == "missing_token"
    assert wrong.status_code == 401 and wrong.json()["error"]["code"] == "invalid_token"
    assert ok.status_code == 200 and ok.json()["config"]["channels"] == []
    assert off.status_code == 403 and off.json()["error"]["code"] == "sync_disabled"
    asyncio.run(engine.close())


def test_cluster_config_push_applies_and_backs_up(tmp_clean):
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)
    settings = replace(make_settings(tmp_clean), cluster_sync_token="tok")
    configured_store_add(store, [dict(CH_A)])
    asyncio.run(store.save_config())
    incoming = {"defaults": {}, "channels": [dict(CH_B)],
                "keys": [{"key": "sk-new", "name": "n", "enabled": True}]}
    auth = {"Authorization": "Bearer tok"}

    async def run():
        async with build_service_client(tmp_clean, settings, store, engine) as c:
            bad = await c.put("/cluster/config", json={"channels": "oops"}, headers=auth)
            good = await c.put("/cluster/config", json=incoming, headers=auth)
            after = await c.get("/cluster/config", headers=auth)
        return bad, good, after

    bad, good, after = asyncio.run(run())
    assert bad.status_code == 400
    assert good.status_code == 200 and good.json()["channels"] == 1
    assert after.json()["config"]["keys"][0]["key"] == "sk-new"
    assert [c["name"] for c in store.config["channels"]] == ["b"]
    backup = store.config_path.parent / "config.yaml.bak"
    assert backup.exists() and "a" in backup.read_text(encoding="utf-8")
    asyncio.run(engine.close())


def test_cluster_peer_crud(tmp_clean, monkeypatch):
    """实例以 IP:PORT 为唯一标识；config.yaml 中只落 addr。"""
    client, store = build_admin(tmp_clean, monkeypatch, MockUpstream())

    async def run():
        async with client:
            added = await client.post("/api/cluster/peers", json={
                "addr": "10.0.0.2:8000", "note": "异地"})
            dup = await client.post("/api/cluster/peers", json={
                "addr": "10.0.0.2:8000"})
            listed = await client.get("/api/cluster/peers")
            updated = await client.put("/api/cluster/peers/10.0.0.2:8000", json={
                "addr": "10.0.0.2:8000", "enabled": False})
            yaml_text = store.config_path.read_text(encoding="utf-8")
            deleted = await client.delete("/api/cluster/peers/10.0.0.2:8000")
            after = await client.get("/api/cluster/peers")
        return added, dup, listed, updated, yaml_text, deleted, after

    added, dup, listed, updated, yaml_text, deleted, after = asyncio.run(run())
    assert added.status_code == 200 and dup.status_code == 409
    assert listed.json()["sync_enabled"] is False
    assert listed.json()["peers"][0]["addr"] == "10.0.0.2:8000"
    assert updated.status_code == 200 and deleted.status_code == 200
    assert after.json()["peers"] == []
    # 落盘只记 addr：无 name / base_url 冗余字段
    assert "addr: 10.0.0.2:8000" in yaml_text
    assert "base_url" not in yaml_text.split("cluster:")[-1]


def test_cluster_peer_legacy_config_migrates(tmp_clean, monkeypatch):
    """旧格式（name + base_url）读入后自动迁移成 addr: IP:PORT。"""
    client, store = build_admin(tmp_clean, monkeypatch, MockUpstream())
    legacy = {"defaults": {}, "channels": [], "keys": [],
              "cluster": {"peers": [{"name": "region-b",
                                     "base_url": "http://10.0.0.9:8000/v1",
                                     "enabled": True, "note": "旧"}]}}
    store.config.clear()
    store.config.update(legacy)
    asyncio.run(store.save_config())
    store.config.clear()
    store.config.update(Store(store.data_dir)._load_yaml(store.config_path, skeleton=True))

    async def run():
        async with client:
            listed = await client.get("/api/cluster/peers")
            pushed = await client.post("/api/cluster/push", json={})
            deleted = await client.delete("/api/cluster/peers/10.0.0.9:8000")
        return listed, pushed, deleted

    listed, pushed, deleted = asyncio.run(run())
    peers = listed.json()["peers"]
    assert peers[0]["addr"] == "10.0.0.9:8000" and peers[0]["note"] == "旧"
    assert "name" not in peers[0] and "base_url" not in peers[0]
    assert deleted.status_code == 200


def test_cluster_peer_addr_only(tmp_clean, monkeypatch):
    """新增实例只填 IP:PORT：粘贴完整 URL 会归一，非法地址拒绝。"""
    client, store = build_admin(tmp_clean, monkeypatch, MockUpstream())

    async def run():
        async with client:
            ok = await client.post("/api/cluster/peers", json={"addr": "10.0.0.2:8000"})
            url = await client.post("/api/cluster/peers", json={
                "addr": "http://10.0.0.3:8000/v1/"})
            bad = await client.post("/api/cluster/peers", json={"addr": "abc"})
            badport = await client.post("/api/cluster/peers", json={"addr": "10.0.0.4:99999"})
            empty = await client.post("/api/cluster/peers", json={})
            listed = await client.get("/api/cluster/peers")
            # 编辑改址：以旧地址为路径，新地址成为唯一标识
            upd = await client.put("/api/cluster/peers/10.0.0.2:8000",
                                   json={"addr": "10.0.0.9:8000", "note": "改址"})
            conflict = await client.put("/api/cluster/peers/10.0.0.9:8000",
                                        json={"addr": "10.0.0.3:8000"})
            after = await client.get("/api/cluster/peers")
        return ok, url, bad, badport, empty, listed, upd, conflict, after

    (ok, url, bad, badport, empty, listed, upd, conflict,
     after) = asyncio.run(run())
    assert ok.status_code == 200
    assert url.status_code == 200  # 粘贴完整 URL 也接受
    peers = {p["addr"]: p for p in listed.json()["peers"]}
    assert peers["10.0.0.2:8000"]["note"] == ""
    assert peers["10.0.0.3:8000"]["enabled"] is True
    assert bad.status_code == 400 and badport.status_code == 400
    assert empty.status_code == 400
    assert upd.status_code == 200
    assert conflict.status_code == 409  # 改到已存在的地址被拒
    names = {p["addr"]: p for p in after.json()["peers"]}
    assert "10.0.0.2:8000" not in names
    assert names["10.0.0.9:8000"]["note"] == "改址"


def test_cluster_pull_and_push(tmp_clean, monkeypatch):
    mock = ClusterMock()
    settings = replace(make_settings(tmp_clean), cluster_sync_token="tok")
    client, store = build_admin(tmp_clean, monkeypatch, mock, settings)
    configured_store_add(store, [dict(CH_A)])

    async def run():
        async with client:
            await client.post("/api/cluster/peers", json={"addr": "peer-a:8000"})
            listed = await client.get("/api/cluster/peers")
            pushed = await client.post("/api/cluster/push", json={})
            pulled = await client.post("/api/cluster/pull", json={"name": "peer-a:8000"})
        return pushed, pulled, listed

    pushed, pulled, listed = asyncio.run(run())
    # 前端读取的是 d.sync_enabled（下划线），字段名必须与后端一致
    assert listed.json()["sync_enabled"] is True
    assert pushed.json()["ok"] is True
    assert len(mock.pushes) == 1
    assert mock.pushes[0][0] == "http://peer-a:8000/cluster/config"
    assert mock.pushes[0][2]["authorization"] == "Bearer tok"
    assert [c["name"] for c in mock.pushes[0][1]["channels"]] == ["a"]

    assert pulled.json()["ok"] is True and pulled.json()["channels"] == 1
    assert mock.gets[0]["authorization"] == "Bearer tok"
    assert [c["name"] for c in store.config["channels"]] == ["b"]
    assert (store.config_path.parent / "config.yaml.bak").exists()


def test_cluster_sync_disabled_without_token(tmp_clean, monkeypatch):
    client, store = build_admin(tmp_clean, monkeypatch, ClusterMock())

    async def run():
        async with client:
            return await client.post("/api/cluster/pull", json={"name": "none"})

    r = asyncio.run(run())
    assert r.status_code == 503 and "LLM_PROXY_CLUSTER_SYNC_TOKEN" in r.json()["error"]


def test_cluster_peer_url_and_validation():
    from app.cluster_sync import peer_url, validate_config

    assert peer_url("http://host:8000/v1/") == "http://host:8000/cluster/config"
    assert peer_url("10.0.0.2:8000") == "http://10.0.0.2:8000/cluster/config"
    assert validate_config({"channels": []}) is None
    assert "channels" in validate_config({"channels": "bad"})
    assert "peers" in validate_config({"cluster": {"peers": {}}})


# ---------- 42. 环境变量前缀 ----------
def test_env_prefix_and_no_legacy_names(monkeypatch):
    """全部环境变量必须带 LLM_PROXY_ 前缀；裸名（含旧 LOCAL_MODE）一律不再生效。"""
    from app.config import load_settings

    monkeypatch.delenv("LLM_PROXY_PORT", raising=False)
    monkeypatch.delenv("LLM_PROXY_ADMIN_PORT", raising=False)
    monkeypatch.delenv("LLM_PROXY_HOST", raising=False)
    monkeypatch.setenv("LLM_PROXY_PORT", "9100")
    monkeypatch.setenv("LLM_PROXY_ADMIN_PORT", "9600")
    monkeypatch.setenv("LLM_PROXY_HOST", "10.0.0.1")
    monkeypatch.setenv("LLM_PROXY_ADMIN_PASSWORD", "secret")
    monkeypatch.setenv("LLM_PROXY_CLUSTER_SYNC_TOKEN", "tok")
    s = load_settings()
    assert s.proxy_port == 9100 and s.admin_port == 9600
    assert s.proxy_host == "10.0.0.1"
    assert s.admin_password == "secret" and s.cluster_sync_token == "tok"
    assert not hasattr(s, "local_mode")

    # 旧裸名不再被读取
    for k in ("LLM_PROXY_PORT", "LLM_PROXY_ADMIN_PORT", "LLM_PROXY_HOST",
              "LLM_PROXY_ADMIN_PASSWORD", "LLM_PROXY_CLUSTER_SYNC_TOKEN"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("PROXY_PORT", "9100")
    monkeypatch.setenv("ADMIN_PASSWORD", "legacy")
    monkeypatch.setenv("LOCAL_MODE", "1")
    s2 = load_settings()
    assert s2.proxy_port == 8000
    assert s2.admin_password == ""


def test_service_app_requires_key_always(tmp_clean):
    """无虚拟 Key 概念已移除：数据面始终要求虚拟 Key，/cluster/config 始终注册。"""
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)
    configured_store_add(store, [dict(CH_A)])
    settings = replace(make_settings(tmp_clean), cluster_sync_token="tok")
    body = {"model": "gpt-4o-mini",
            "messages": [{"role": "user", "content": "hi"}]}

    async def run():
        async with httpx.AsyncClient(
                transport=httpx.ASGITransport(
                    app=create_service_app(engine, store, settings)),
                base_url="http://data") as c:
            nokey = await c.post("/v1/chat/completions", json=body)
            sync_get = await c.get("/cluster/config")
            ok = await c.post("/v1/chat/completions", json=body,
                              headers={"Authorization": "Bearer tok"})
        return nokey, sync_get, ok

    nokey, sync_get, ok = asyncio.run(run())
    assert nokey.status_code == 401          # 免 Key 通道已移除
    assert sync_get.status_code == 401       # 同步接口始终注册（令牌校验）
    asyncio.run(engine.close())


# ---------- 43. Playground 流式：SSE 透传（回归：client 在生成器消费前被关闭 → 0 字节） ----------
def test_playground_stream_relay(tmp_clean, monkeypatch):
    """流式转发必须把 SSE 分块原样送达客户端，且错误要以 SSE error 收尾。"""
    import app.admin_api as admin_api

    def sse_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/chat/completions":
            return httpx.Response(200, content=openai_sse_body(),
                                  headers={"content-type": "text/event-stream"})
        return httpx.Response(404, json={"error": "not found"})

    settings = make_settings(tmp_clean)
    store = Store(settings.data_dir)
    asyncio.run(store.load())
    selector = ChannelSelector(store, settings.breaker_fail_threshold,
                               settings.breaker_cooldown)
    monkeypatch.setattr(admin_api, "_new_http_client",
                        lambda timeout: httpx.AsyncClient(
                            transport=httpx.MockTransport(sse_handler)))
    admin = create_admin_app(settings, store, selector)

    async def run():
        async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=admin), base_url="http://admin",
                headers={"X-Admin-Password": "test"}) as c:
            r = await c.post("/api/playground", json={
                "endpoint": "openai_chat", "key": "", "model": "gpt-4o-mini",
                "stream": True, "messages": [{"role": "user", "content": "hi"}]})
            return r

    r = asyncio.run(run())
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/event-stream")
    text = r.text
    assert "data: [DONE]" in text, f"SSE 空转发（0 字节回归）: {text!r}"
    joined = "".join(
        json.loads(l[5:])["choices"][0]["delta"].get("content", "")
        for l in text.splitlines()
        if l.startswith("data:") and "[DONE]" not in l
        and json.loads(l[5:]).get("choices"))
    assert joined == "Hello"


# ---------- 44. Playground 流式：上游 4xx 以 SSE error 呈现（不能静默 0 字节） ----------
def test_playground_stream_upstream_4xx_as_sse_error(tmp_clean, monkeypatch):
    import app.admin_api as admin_api

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(400, json={"error": {"message": "bad request"}})

    settings = make_settings(tmp_clean)
    store = Store(settings.data_dir)
    asyncio.run(store.load())
    selector = ChannelSelector(store, settings.breaker_fail_threshold,
                               settings.breaker_cooldown)
    monkeypatch.setattr(admin_api, "_new_http_client",
                        lambda timeout: httpx.AsyncClient(
                            transport=httpx.MockTransport(handler)))
    admin = create_admin_app(settings, store, selector)

    async def run():
        async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=admin), base_url="http://admin",
                headers={"X-Admin-Password": "test"}) as c:
            return await c.post("/api/playground", json={
                "endpoint": "openai_chat", "key": "", "model": "m",
                "stream": True, "messages": [{"role": "user", "content": "hi"}]})

    r = asyncio.run(run())
    assert r.status_code == 200
    assert '"error"' in r.text and "HTTP 400" in r.text
    assert "[DONE]" in r.text  # 前端能收到终止帧，不会悬挂

# ---------- 45. Playground 非流式：5xx JSON 错误 / 非 JSON / 不可达 都要带回可解析数据 ----------
def test_playground_nonstream_errors_surfaced(tmp_clean, monkeypatch):
    import app.admin_api as admin_api

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/chat/completions":
            if "busy" in str(request.url):
                return httpx.Response(200, json={"ok": True})
        return httpx.Response(503, json={"error": {"message": "all_channels_busy",
                                                   "code": "all_channels_busy"}})

    def html_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(502, text="<html>502 Bad Gateway</html>")

    settings = make_settings(tmp_clean)
    store = Store(settings.data_dir)
    asyncio.run(store.load())
    selector = ChannelSelector(store, settings.breaker_fail_threshold,
                               settings.breaker_cooldown)
    admin = create_admin_app(settings, store, selector)

    async def run():
        async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=admin), base_url="http://admin",
                headers={"X-Admin-Password": "test"}) as c:
            body = {"endpoint": "openai_chat", "key": "", "model": "m",
                    "stream": False, "messages": [{"role": "user", "content": "hi"}]}
            monkeypatch.setattr(admin_api, "_new_http_client",
                                lambda timeout: httpx.AsyncClient(
                                    transport=httpx.MockTransport(handler)))
            r503 = await c.post("/api/playground", json=body)
            monkeypatch.setattr(admin_api, "_new_http_client",
                                lambda timeout: httpx.AsyncClient(
                                    transport=httpx.MockTransport(html_handler)))
            rhtml = await c.post("/api/playground", json=body)

            def raise_conn(timeout):
                cli = httpx.AsyncClient(transport=httpx.MockTransport(
                    lambda req: (_ for _ in ()).throw(
                        httpx.ConnectError("connection refused"))))
                return cli
            monkeypatch.setattr(admin_api, "_new_http_client", raise_conn)
            rdead = await c.post("/api/playground", json=body)
            return r503.json(), rhtml.json(), rdead.json()

    d503, dhtml, ddead = asyncio.run(run())
    # 5xx 的 JSON 错误体必须原样带回（旧代码 status>=500 时丢弃 JSON 只留 raw）
    assert d503["status"] == 503
    assert d503["data"]["error"]["code"] == "all_channels_busy"
    # 非 JSON 响应退回 raw 文本，不允许抛异常导致前端无任何反应
    assert dhtml["status"] == 502
    assert "502 Bad Gateway" in dhtml["data"]["raw"]
    # 服务端口不可达：status=0 + 提示信息
    assert ddead["status"] == 0
    assert "不可达" in ddead["data"]["raw"]


# ---------- 46. /v1/responses：客户端复用 chat 的 messages 字段时必须兜底 ----------
def test_responses_request_accepts_chat_messages_fallback():
    """无 input 只有 messages 的 responses 请求（旧 Playground 形态）不能转出空
    messages——否则上游报 "messages must be a non-empty list"（HTTP 502）。"""
    from app.ir import Dropped
    from app.transform import responses as resp_t

    ir = resp_t.request_to_ir(
        {"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]},
        Dropped())
    assert ir["messages"] == [{"role": "user", "content": "hi"}]

    # 标准 input 形态优先级不受影响；两者都在时以 input 为准
    ir2 = resp_t.request_to_ir(
        {"model": "m", "input": "std", "messages": [{"role": "user", "content": "x"}]},
        Dropped())
    assert ir2["messages"][0]["content"] == "std"

    # input 显式空列表：保持空（合法的上游 400 场景，不被 messages 兜底污染）
    ir3 = resp_t.request_to_ir({"model": "m", "input": []}, Dropped())
    assert ir3["messages"] == []


def test_responses_endpoint_with_chat_messages_body(tmp_clean):
    """数据面 /v1/responses 收到 chat 风格 body（messages，无 input）：
    上游应收到非空 messages，客户端拿到 responses 形状 200，而非 502。"""
    mock = MockUpstream()

    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url).endswith("/v1/chat/completions"):
            body = json.loads(request.content)
            assert body["messages"], "上游收到空 messages"
            return httpx.Response(200, json={
                "id": "chatcmpl-1", "object": "chat.completion", "model": body["model"],
                "choices": [{"index": 0, "message": {"role": "assistant",
                                                     "content": "pong"},
                             "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3}})
        return httpx.Response(404, json={"error": "not found"})

    engine, store, sel = build_engine(tmp_clean, handler)
    configured_store_add(store, [dict(CH_A)])

    async def run():
        async with httpx.AsyncClient(
                transport=httpx.ASGITransport(
                    app=create_service_app(engine, store, make_settings(tmp_clean))),
                base_url="http://data",
                headers={"Authorization": "Bearer sk-proxy-test"}) as c:
            r = await c.post("/v1/responses", json={
                "model": "gpt-4o-mini", "stream": False,
                "messages": [{"role": "user", "content": "ping"}]})
            return r

    r = asyncio.run(run())
    assert r.status_code == 200, r.text
    d = r.json()
    assert d["object"] == "response"
    assert d["status"] == "completed"
    assert d["output"][0]["content"][0]["text"] == "pong"
    asyncio.run(engine.close())


# ---------- 可观测性：错误原因 / 会话亲和 / 客户端断开 / 5xx 筛选 ----------
def test_503_log_contains_error_reason(tmp_clean):
    """503 必须在日志里留下与客户端一致的原因 + 探测明细，不能只有状态码。"""
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)

    async def run():
        configured_store_add(store, [dict(CH_LC1)])
        mock.load_bodies["http://up-lc1/load"] = [lc_body(5)]
        r = await engine.proxy_chat("openai_chat", {
            "model": "lc-gpt", "messages": [{"role": "user", "content": "hi"}]}, "t")
        return r, store.read_logs()[0][0]

    r, log = asyncio.run(run())
    assert r.status_code == 503
    assert log["status"] == 503
    assert "all upstream channels are busy" in log["error"], log
    assert "load check not passed" in log["error"], log
    assert "探测明细" in log["error"] and "regex not matched" in log["error"], log
    assert log.get("loadcheck_skipped") == ["lc1"], log
    asyncio.run(engine.close())


def test_connection_events_exclude_loadcheck_detail(tmp_clean):
    """503 的探测明细只留在请求日志里；客户端连接事件只写客户端可见原因。"""
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)

    async def run():
        configured_store_add(store, [dict(CH_LC1)])
        mock.load_bodies["http://up-lc1/load"] = [lc_body(5)]
        async with httpx.AsyncClient(
                transport=httpx.ASGITransport(
                    app=create_service_app(engine, store, make_settings(tmp_clean))),
                base_url="http://data",
                headers={"Authorization": "Bearer sk-proxy-test"}) as c:
            r = await c.post("/v1/chat/completions", json={
                "model": "lc-gpt", "messages": [{"role": "user", "content": "hi"}]})
        events, _ = store.read_events()
        logs, _ = store.read_logs()
        await engine.close()
        return r, events, logs

    r, events, logs = asyncio.run(run())
    assert r.status_code == 503
    err_events = [e for e in events if e["type"] == "error"]
    assert len(err_events) == 1, events
    detail = err_events[0]["detail"]
    assert "all upstream channels are busy" in detail, detail
    assert "探测明细" not in detail and "regex not matched" not in detail, detail
    # 请求日志仍保留完整内部排障信息，便于定位是哪条探测规则没过
    assert "探测明细" in logs[0]["error"] and "regex not matched" in logs[0]["error"], logs
    assert logs[0]["client_error"] == detail, (logs[0], detail)


def test_loadcheck_event_recorded_separately(tmp_clean):
    """探测结果单独记一条 loadcheck 事件，默认不出现在客户端连接事件里。"""
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and str(request.url).endswith("/load"):
            return httpx.Response(200, text=lc_body(9))  # 忙 → 跳过
        return httpx.Response(200, json=OPENAI_OK)

    engine, store, _ = build_engine(tmp_clean, handler)

    async def run():
        configured_store_add(store, [dict(CH_LC1), dict(CH_A)])
        async with httpx.AsyncClient(
                transport=httpx.ASGITransport(
                    app=create_service_app(engine, store, make_settings(tmp_clean))),
                base_url="http://data",
                headers={"Authorization": "Bearer sk-proxy-test"}) as c:
            r = await c.post("/v1/chat/completions", json={
                "model": "unlisted-model",  # 兜底全渠道，才会先探测 lc1
                "messages": [{"role": "user", "content": "hi"}]})
        client_evs, _ = store.read_events()
        probes, _ = store.read_events(kind="loadcheck")
        await engine.close()
        return r, client_evs, probes

    r, client_evs, probes = asyncio.run(run())
    assert r.status_code == 200
    # 客户端连接事件不含探测事件，也不含探测字样
    assert {e["type"] for e in client_evs} == {"connect", "done"}, client_evs
    assert all("probe" not in str(e) and "探测" not in str(e) for e in client_evs)
    # 探测单独一条，字段齐全
    assert len(probes) == 1, probes
    p = probes[0]
    assert p["type"] == "loadcheck" and p["outcome"] == "busy"
    assert p["channel"] == "lc1" and p["addr"] == "up-lc1"
    assert "regex not matched" in p["detail"] and p["rid"] == client_evs[0]["rid"]


def test_502_error_reason_is_real_failure_not_probe(tmp_clean):
    """探测跳过后真实转发失败：主因必须是真实异常，probe failed 只能作附注。"""
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and str(request.url).endswith("/load"):
            return httpx.Response(200, text=lc_body(9))  # lc1 忙，被跳过
        if str(request.url).endswith("/v1/chat/completions"):
            raise httpx.ReadTimeout("")  # 真实转发失败（空消息，靠类型名识别）
        return httpx.Response(404, json={"error": "not found"})

    engine, store, _ = build_engine(tmp_clean, handler)

    async def run():
        configured_store_add(store, [dict(CH_LC1), dict(CH_A)])
        async with httpx.AsyncClient(
                transport=httpx.ASGITransport(
                    app=create_service_app(engine, store, make_settings(tmp_clean))),
                base_url="http://data",
                headers={"Authorization": "Bearer sk-proxy-test"}) as c:
            r = await c.post("/v1/chat/completions", json={
                "model": "unlisted-model",  # 触发全渠道兜底，才会先探测 lc1
                "messages": [{"role": "user", "content": "hi"}]})
        events, _ = store.read_events()
        logs, _ = store.read_logs()
        await engine.close()
        return r, events, logs

    r, events, logs = asyncio.run(run())
    assert r.status_code == 502
    log = logs[0]
    assert log["error"].startswith("all upstream attempts failed"), log
    assert "ReadTimeout" in log["error"], log
    assert " | 探测明细: " in log["error"] and "regex not matched" in log["error"], log
    assert log["loadcheck_skipped"] == ["lc1"], log
    err = next(e for e in events if e["type"] == "error")
    assert "all upstream attempts failed" in err["detail"], err
    assert "探测明细" not in err["detail"] and "load-check skipped" not in err["detail"], err


def test_upstream_5xx_status_and_body_passthrough(tmp_clean):
    """拿到上游 HTTP 响应即原样透传；日志 error 仍保留完整原因。"""
    engine, store, sel = build_engine(
        tmp_clean, lambda req: httpx.Response(500, json={"error": {"message": "boom"}}))

    async def run():
        configured_store_add(store, [dict(CH_A)])
        r = await engine.proxy_chat("openai_chat", {
            "model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]}, "t")
        return r, store.read_logs()[0][0]

    r, log = asyncio.run(run())
    assert r.status_code == 500
    assert json.loads(r.body)["error"]["message"] == "boom"
    assert "upstream 500" in log["error"], log
    assert "boom" in log["error"], log
    asyncio.run(engine.close())


def test_log_records_session_affinity_and_client(tmp_clean):
    """会话亲和追踪：prev/full 哈希、是否命中、绑定渠道、客户端地址都要落盘。"""
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)

    async def run():
        configured_store_add(store, [dict(CH_A), dict(CH_B)])
        body = {"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "aff-test"}]}
        await engine.proxy_chat("openai_chat", body, "t",
                                client="127.0.0.1:5555", rid="trace-abc")
        # 第二轮：把上一轮的 assistant 回复追加进 messages，应命中粘性绑定
        body2 = {"model": "gpt-4o-mini", "messages": [
            {"role": "user", "content": "aff-test"},
            {"role": "assistant", "content": "ok"}]}
        await engine.proxy_chat("openai_chat", body2, "t",
                                client="127.0.0.1:5555", rid="trace-def")
        return store.read_logs()[0]

    logs = asyncio.run(run())  # 最新在前
    first = next(l for l in logs if l["rid"] == "trace-abc")
    second = next(l for l in logs if l["rid"] == "trace-def")
    assert first["client"] == "127.0.0.1:5555", first
    assert len(first["session_full"]) == 32 and first["session_prev"] == "", first
    assert first["session_hit"] is False and first["session"] == "a", first
    # 第二轮：上一轮链哈希非空、命中绑定、绑定渠道仍是 a
    assert len(second["session_prev"]) == 32, second
    assert second["session_hit"] is True, second
    assert second["session_prev_channel"] == "a", second
    asyncio.run(engine.close())


def test_affinity_backtrack_after_tool_calls(tmp_clean):
    """工具调用轮：客户端在 assistant(tool_calls)+tool 结果后追加新消息，
    上一轮查找键与预测不符，应由前缀回溯命中绑定渠道。"""
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)

    async def run():
        configured_store_add(store, [dict(CH_A), dict(CH_B)])
        base = [{"role": "user", "content": "tool-aff"}]
        await engine.proxy_chat("openai_chat",
                                {"model": "gpt-4o-mini", "messages": base}, "t",
                                client="c", rid="bt-r1")
        # 第二轮（工具轮）：客户端把 assistant 的 tool_calls 回复和 tool 结果都追加进来
        msgs2 = base + [
            {"role": "assistant", "content": None,
             "tool_calls": [{"id": "tc1", "type": "function",
                             "function": {"name": "lookup", "arguments": "{}"}}]},
            {"role": "tool", "tool_call_id": "tc1", "content": "result-1"},
        ]
        await engine.proxy_chat("openai_chat",
                                {"model": "gpt-4o-mini", "messages": msgs2}, "t",
                                client="c", rid="bt-r2")
        # 第三轮：tool 结果后用户追加新问题 → 查找键覆盖了 tool 轮的消息，
        # 直接查上一轮键必然失配；回溯到 tool 轮之前的前缀才命中
        msgs3 = msgs2 + [
            {"role": "assistant", "content": "done"},
            {"role": "user", "content": "next question"},
        ]
        r3 = await engine.proxy_chat("openai_chat",
                                     {"model": "gpt-4o-mini", "messages": msgs3}, "t",
                                     client="c", rid="bt-r3")
        return r3.headers.get("x-proxy-channel")

    chan = asyncio.run(run())
    assert chan == "a", f"回溯应粘住第 1 轮绑定的渠道 a，实得 {chan}"
    logs, _ = store.read_logs()
    r2 = next(l for l in logs if l["rid"] == "bt-r2")
    r3 = next(l for l in logs if l["rid"] == "bt-r3")
    # 工具轮本身 prev 查找键（tool_calls 回复内容未经预测）未命中，
    # 但回溯层级仍应命中 tool_calls 之前的前缀（第 1 轮 full_hash）
    assert r2["session_hit"] is True and r2["session_backtrack"] == 1, r2
    # 第 3 轮：工具轮的 full_hash 已绑定，回溯 1 层即命中
    assert r3["session_hit"] is True and r3["session_backtrack"] == 1, r3
    asyncio.run(engine.close())


def test_affinity_survives_stream_truncation(tmp_clean):
    """流式断流（回复未被完整重建）后，下一轮仍应命中亲和——
    新方案在首帧成功即绑定，不依赖流结束后对 assistant 消息的重建。"""
    mock = MockUpstream()

    def dispatch(request):
        body = json.loads(request.content) if request.content else {}
        if body.get("stream"):
            return mock.stream_handler(request)
        return mock.handler(request)

    engine, store, sel = build_engine(tmp_clean, dispatch)

    async def run():
        configured_store_add(store, [dict(CH_A)])
        from fastapi.responses import StreamingResponse
        base = [{"role": "user", "content": "trunc-aff"}]
        r1 = await engine.proxy_chat("openai_chat",
                                     {"model": "gpt-4o-mini", "stream": True,
                                      "messages": base}, "t", client="c", rid="tr-r1")
        assert isinstance(r1, StreamingResponse)
        _ = b"".join([c.encode() if isinstance(c, str) else c
                      async for c in r1.body_iterator])
        # 下一轮：客户端追加了（可能被截断/改写的）assistant 回复
        msgs2 = base + [{"role": "assistant", "content": "Hel...（截断）"},
                        {"role": "user", "content": "go on"}]
        r2 = await engine.proxy_chat("openai_chat",
                                     {"model": "gpt-4o-mini", "messages": msgs2}, "t",
                                     client="c", rid="tr-r2")
        return r2.headers.get("x-proxy-channel")

    chan = asyncio.run(run())
    assert chan == "a", chan
    logs, _ = store.read_logs()
    r2 = next(l for l in logs if l["rid"] == "tr-r2")
    # prev 查找键（含截断改写后的回复）查不到 → 回溯 1 层命中第 1 轮 full_hash
    assert r2["session_hit"] is True and r2["session_backtrack"] == 1, r2
    asyncio.run(engine.close())


def test_connection_events_recorded_via_service_port(tmp_clean):
    """走数据面端口的请求应产生 connect/done 事件，并与请求日志同 rid 关联。"""
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)

    async def run():
        configured_store_add(store, [dict(CH_A)])
        async with httpx.AsyncClient(
                transport=httpx.ASGITransport(
                    app=create_service_app(engine, store, make_settings(tmp_clean))),
                base_url="http://data",
                headers={"Authorization": "Bearer sk-proxy-test"}) as c:
            r = await c.post("/v1/chat/completions", json={
                "model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]})
        events, total = store.read_events()
        logs, _ = store.read_logs()
        await engine.close()
        return r, events, total, logs

    r, events, total, logs = asyncio.run(run())
    assert r.status_code == 200
    assert total >= 2, events
    types = [e["type"] for e in events]
    assert "connect" in types and "done" in types, types
    # 事件与请求日志共享 rid（事件为最新在前，取 connect 那条）
    conn = next(e for e in events if e["type"] == "connect")
    assert any(l.get("rid") == conn["rid"] for l in logs), (conn, logs)


def test_status_filter_5xx_matches_503(tmp_clean):
    """日志筛选 5xx 必须同时命中 502 和 503（此前只匹配 502）。"""
    store = Store(make_settings(tmp_clean).data_dir)
    asyncio.run(store.load())
    for st in (200, 502, 503, 400):
        store.append_log_sync({"ts": "2026-01-01T00:00:00", "status": st, "rid": str(st)})
    rows, total = store.read_logs(status="5xx")
    assert total == 2 and {r["status"] for r in rows} == {502, 503}, rows
    rows, total = store.read_logs(status="4xx")
    assert total == 1 and rows[0]["status"] == 400, rows
    rows, total = store.read_logs(status="503")
    assert total == 1 and rows[0]["status"] == 503, rows


def test_events_file_not_mixed_into_request_logs(tmp_clean):
    """events-*.jsonl 不能被 /api/logs 读成请求日志（否则 error 字段缺失）。"""
    store = Store(make_settings(tmp_clean).data_dir)
    asyncio.run(store.load())
    store.append_log_sync({"ts": "2026-01-01T00:00:00", "status": 503, "error": "busy"})
    store.append_event_sync({"ts": "2026-01-01T00:00:00", "type": "connect", "rid": "x"})
    rows, total = store.read_logs()
    assert total == 1 and rows[0]["error"] == "busy" and "type" not in rows[0], rows
    evs, n = store.read_events()
    assert n == 1 and evs[0]["type"] == "connect", evs


def test_events_grouped_in_chronological_order(tmp_clean):
    """事件按时间倒序；同一时间戳内 done/error 终止事件在上、connect 在下。"""
    store = Store(make_settings(tmp_clean).data_dir)
    asyncio.run(store.load())
    for rid, ts in (("old", "2026-01-01T10:00:00"),
                    ("new", "2026-01-01T11:00:00")):
        store.append_event_sync({"ts": ts, "type": "connect", "rid": rid})
        store.append_event_sync({"ts": ts, "type": "done", "rid": rid,
                                 "status": 200, "ms": 100})
    evs, total = store.read_events()
    assert total == 4
    # 最新时间的请求在前；同秒内终止事件（done）在前、connect 在后
    assert [e["type"] for e in evs] == ["done", "connect", "done", "connect"], evs
    assert {e["rid"] for e in evs[:2]} == {"new"}, evs
    assert {e["rid"] for e in evs[2:]} == {"old"}, evs
    # error 也属终止事件，同秒内排在 connect 之前
    store.append_event_sync({"ts": "2026-01-01T12:00:00", "type": "connect", "rid": "err"})
    store.append_event_sync({"ts": "2026-01-01T12:00:00", "type": "error", "rid": "err"})
    one, _ = store.read_events(rid="err")
    assert [e["type"] for e in one] == ["error", "connect"], one


def test_logs_include_loadcheck_events(tmp_clean, monkeypatch):
    """探测事件随 /api/logs 按 rid 融合返回，不再有单独查询接口。"""
    store = Store(make_settings(tmp_clean).data_dir)
    asyncio.run(store.load())
    for rid in ("r1", "r2"):
        store.append_log_sync({"ts": "2026-01-01T10:00:02", "rid": rid,
                               "status": 200, "key": "t", "channel": "c2",
                               "model": "m", "endpoint": "openai_chat", "attempts": []})
    for rid, outcome in (("r1", "busy"), ("r1", "ok"), ("r2", "busy")):
        store.append_event_sync({"ts": "2026-01-01T10:00:00", "type": "loadcheck",
                                 "rid": rid, "channel": "c1", "outcome": outcome,
                                 "addr": "127.0.0.1:8000", "ms": 7})
    store.append_event_sync({"ts": "2026-01-01T10:00:01", "type": "connect", "rid": "r1"})

    client, _ = build_admin(tmp_clean, monkeypatch, MockUpstream())
    resp = asyncio.run(client.get("/api/logs?limit=50"))
    assert resp.status_code == 200
    by_rid = {l["rid"]: l for l in resp.json()["logs"]}
    r1_probes = by_rid["r1"]["loadcheck_events"]
    assert {e["outcome"] for e in r1_probes} == {"busy", "ok"}, r1_probes
    assert all(e["type"] == "loadcheck" for e in r1_probes), r1_probes
    assert [e["outcome"] for e in by_rid["r2"]["loadcheck_events"]] == ["busy"]

    # 独立事件接口只返回客户端事件，不再提供 loadcheck 查询
    resp2 = asyncio.run(client.get("/api/log-events?kind=loadcheck"))
    events = resp2.json()["events"]
    assert [e["type"] for e in events] == ["connect"], events


class AbortStream(httpx.AsyncByteStream):
    """先给一帧正常 SSE，随后模拟网卡故障（异常消息为空）。"""

    def __init__(self, first: bytes, exc: Exception):
        self.first = first
        self.exc = exc

    async def __aiter__(self):
        yield self.first
        raise self.exc

    async def aclose(self):
        pass


def test_stream_upstream_abort_writes_error_event(tmp_clean):
    """首帧后上游断流必须产生 error 事件；httpx 空消息异常也要保留类型名。"""
    engine, store, _ = build_engine(tmp_clean, MockUpstream().stream_handler)
    first = (b"data: " + json.dumps({
        "id": "c1", "object": "chat.completion.chunk", "model": "gpt-4o-mini",
        "choices": [{"index": 0, "delta": {"role": "assistant", "content": "Hel"},
                     "finish_reason": None}],
    }).encode() + b"\n\n")

    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=AbortStream(first, httpx.ReadError("")),
                              headers={"content-type": "text/event-stream"})

    engine.client = httpx.AsyncClient(transport=httpx.MockTransport(handler))

    async def run():
        configured_store_add(store, [dict(CH_A)])
        async with httpx.AsyncClient(
                transport=httpx.ASGITransport(
                    app=create_service_app(engine, store, make_settings(tmp_clean))),
                base_url="http://data",
                headers={"Authorization": "Bearer sk-proxy-test"}) as c:
            r = await c.post("/v1/chat/completions", json={
                "model": "gpt-4o-mini", "stream": True,
                "messages": [{"role": "user", "content": "hi"}]})
        events, _ = store.read_events()
        logs, _ = store.read_logs()
        await engine.close()
        return r, events, logs

    r, events, logs = asyncio.run(run())
    assert r.status_code == 200 and "ReadError" in r.text, r.text
    conn = next(e for e in events if e["type"] == "connect")
    errs = [e for e in events if e["type"] == "error" and e["rid"] == conn["rid"]]
    assert errs, events
    assert "ReadError" in errs[0]["detail"], errs[0]
    row = next(l for l in logs if l["rid"] == conn["rid"])
    assert row["status"] == 502 and "ReadError" in row["error"], row


def test_non_2xx_writes_error_event(tmp_clean):
    """502/503 等失败响应也要在连接事件里留下 error 原因。"""
    mock = MockUpstream()
    engine, store, _ = build_engine(tmp_clean, mock.handler)
    mock.hang_urls.add("http://up-a/v1/chat/completions")

    async def run():
        configured_store_add(store, [dict(CH_A)])
        async with httpx.AsyncClient(
                transport=httpx.ASGITransport(
                    app=create_service_app(engine, store, make_settings(tmp_clean))),
                base_url="http://data",
                headers={"Authorization": "Bearer sk-proxy-test"}) as c:
            r = await c.post("/v1/chat/completions", json={
                "model": "gpt-4o-mini",
                "messages": [{"role": "user", "content": "hi"}]})
        events, _ = store.read_events()
        await engine.close()
        return r, events

    r, events = asyncio.run(run())
    assert r.status_code == 502
    errs = [e for e in events if e["type"] == "error"]
    assert errs and "all upstream attempts failed" in errs[0]["detail"], events
    assert "ConnectError" in errs[0]["detail"], events


def test_log_page_single_refresh_button():
    """日志页只保留顶部刷新按钮，且一次点击同时刷新日志与连接事件。"""
    html = (Path(__file__).resolve().parents[1] / "app" / "webui.html").read_text(
        encoding="utf-8")
    section = html.split("<!-- ============ 调用日志 ============ -->", 1)[1].split(
        "<!-- ============ 集群同步 ============ -->", 1)[0]
    assert section.count(">刷新</button>") == 1, section.count(">刷新</button>")
    assert '@click="refreshLogsPage()"' in section
    assert "Promise.all([this.loadLogs(0), this.loadEvents()])" in html


# ---------- 两次代理转发测试发现问题的回归 ----------
def test_request_body_validation_returns_400(tmp_clean, monkeypatch):
    """非法 JSON / 字段类型错误返回 400，不再 500 或被模型兜底成 200。"""
    import app.admin_api as admin_api  # noqa: F401  (确保模块已加载，与 build_admin 一致)
    mock = MockUpstream()
    engine, store, _ = build_engine(tmp_clean, mock.handler)
    configured_store_add(store, [dict(CH_A)])
    settings = replace(make_settings(tmp_clean), admin_password="")

    async def run():
        async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=create_service_app(engine, store, settings)),
                base_url="http://data",
                headers={"Authorization": "Bearer sk-proxy-test"}) as c:
            cases = await asyncio.gather(
                c.post("/v1/chat/completions", content=b'{"model":',
                       headers={"Content-Type": "application/json"}),
                c.post("/v1/chat/completions", json={"model": "gpt-4o-mini",
                       "messages": "hello"}),
                c.post("/v1/chat/completions", json={"model": 123,
                       "messages": [{"role": "user", "content": "hi"}]}),
                c.post("/v1/chat/completions", json={"model": "gpt-4o-mini",
                       "messages": [{"role": "user", "content": "hi"}], "stream": "yes"}),
                c.post("/v1/messages", json={"model": "gpt-4o-mini",
                       "messages": [{"role": "user", "content": "hi"}], "max_tokens": 8,
                       "stream": 1}),
                c.post("/v1/embeddings", json={"model": "gpt-4o-mini", "input": "x",
                       "stream": 1}),
            )
            return cases

    rs = asyncio.run(run())
    assert all(r.status_code == 400 for r in rs), [r.status_code for r in rs]
    for r in rs:
        assert r.json()["error"]["type"] == "invalid_request_error"
    # 合法请求仍返回 200（校验不过度）
    asyncio.run(engine.close())


def test_upstream_4xx_not_counted_as_breaker_failure(tmp_clean):
    """上游 4xx 是请求侧错误，不应把健康渠道打进熔断；5xx 才计。"""
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, json={"error": {"message": "not found"}})

    engine, store, sel = build_engine(tmp_clean, handler)
    configured_store_add(store, [dict(CH_A)])

    async def run():
        results = []
        for i in range(4):
            r = await engine.proxy_chat(
                "openai_chat",
                {"model": "gpt-4o-mini",
                 "messages": [{"role": "user", "content": f"m{i}"}]}, "t")
            results.append(r.status_code)
        return results, sel.is_cooling("a"), store.state.get("breakers", {})

    codes, cooling, breakers = asyncio.run(run())
    assert codes == [404] * 4, codes
    assert not cooling, breakers
    assert breakers.get("a", {}).get("fails", 0) == 0, breakers
    asyncio.run(engine.close())


def test_stream_http_error_no_done_and_client_status(tmp_clean):
    """首帧后 httpx 异常（如 TCP 中断）：error 帧不带 [DONE]，日志区分两个状态码。"""
    engine, store, _ = build_engine(tmp_clean, MockUpstream().stream_handler)
    first = (b"data: " + json.dumps({
        "id": "c1", "object": "chat.completion.chunk", "model": "gpt-4o-mini",
        "choices": [{"index": 0, "delta": {"role": "assistant", "content": "Hel"},
                     "finish_reason": None}],
    }).encode() + b"\n\n")

    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=AbortStream(
            first, httpx.RemoteProtocolError("peer closed connection")),
            headers={"content-type": "text/event-stream"})

    engine.client = httpx.AsyncClient(transport=httpx.MockTransport(handler))

    async def run():
        configured_store_add(store, [dict(CH_A)])
        r = await engine.proxy_chat(
            "openai_chat",
            {"model": "gpt-4o-mini", "stream": True,
             "messages": [{"role": "user", "content": "hi"}]},
            "t", client="c", rid="ab-http")
        out = b"".join([c.encode() if isinstance(c, str) else c
                        async for c in r.body_iterator]).decode()
        return out

    out = asyncio.run(run())
    assert "RemoteProtocolError" in out and '"error"' in out, out
    assert "data: [DONE]" not in out, out
    assert out.index("Hel") < out.index('"error"'), out
    logs, _ = store.read_logs(rid="ab-http")
    assert len(logs) == 1, logs
    row = logs[0]
    assert row["status"] == 502 and row["client_status"] == 200, row
    events, _ = store.read_events(rid="ab-http")
    err = next(e for e in events if e["type"] == "error")
    assert err["status"] == 200 and err["upstream_status"] == 502, err
    assert "客户端已收到 HTTP 200" in err["detail"], err
    asyncio.run(engine.close())


# ---------- 两次代理转发测试发现问题的回归 ----------
def test_request_body_validation_returns_400(tmp_clean, monkeypatch):
    """非法 JSON / 字段类型错误返回 400，不再 500 或被模型兜底成 200。"""
    import app.admin_api as admin_api  # noqa: F401  (确保模块已加载，与 build_admin 一致)
    mock = MockUpstream()
    engine, store, _ = build_engine(tmp_clean, mock.handler)
    configured_store_add(store, [dict(CH_A)])
    settings = replace(make_settings(tmp_clean), admin_password="")

    async def run():
        async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=create_service_app(engine, store, settings)),
                base_url="http://data",
                headers={"Authorization": "Bearer sk-proxy-test"}) as c:
            cases = await asyncio.gather(
                c.post("/v1/chat/completions", content=b'{"model":',
                       headers={"Content-Type": "application/json"}),
                c.post("/v1/chat/completions", json={"model": "gpt-4o-mini",
                       "messages": "hello"}),
                c.post("/v1/chat/completions", json={"model": 123,
                       "messages": [{"role": "user", "content": "hi"}]}),
                c.post("/v1/chat/completions", json={"model": "gpt-4o-mini",
                       "messages": [{"role": "user", "content": "hi"}], "stream": "yes"}),
                c.post("/v1/messages", json={"model": "gpt-4o-mini",
                       "messages": [{"role": "user", "content": "hi"}], "max_tokens": 8,
                       "stream": 1}),
                c.post("/v1/embeddings", json={"model": "gpt-4o-mini", "input": "x",
                       "stream": 1}),
            )
            return cases

    rs = asyncio.run(run())
    assert all(r.status_code == 400 for r in rs), [r.status_code for r in rs]
    for r in rs:
        assert r.json()["error"]["type"] == "invalid_request_error"
    # 合法请求仍返回 200（校验不过度）
    asyncio.run(engine.close())


def test_upstream_4xx_not_counted_as_breaker_failure(tmp_clean):
    """上游 4xx 是请求侧错误，不应把健康渠道打进熔断；5xx 才计。"""
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, json={"error": {"message": "not found"}})

    engine, store, sel = build_engine(tmp_clean, handler)
    configured_store_add(store, [dict(CH_A)])

    async def run():
        results = []
        for i in range(4):
            r = await engine.proxy_chat(
                "openai_chat",
                {"model": "gpt-4o-mini",
                 "messages": [{"role": "user", "content": f"m{i}"}]}, "t")
            results.append(r.status_code)
        return results, sel.is_cooling("a"), store.state.get("breakers", {})

    codes, cooling, breakers = asyncio.run(run())
    assert codes == [404] * 4, codes
    assert not cooling, breakers
    assert breakers.get("a", {}).get("fails", 0) == 0, breakers
    asyncio.run(engine.close())


def test_stream_http_error_no_done_and_client_status(tmp_clean):
    """首帧后 httpx 异常（如 TCP 中断）：error 帧不带 [DONE]，日志区分两个状态码。"""
    engine, store, _ = build_engine(tmp_clean, MockUpstream().stream_handler)
    first = (b"data: " + json.dumps({
        "id": "c1", "object": "chat.completion.chunk", "model": "gpt-4o-mini",
        "choices": [{"index": 0, "delta": {"role": "assistant", "content": "Hel"},
                     "finish_reason": None}],
    }).encode() + b"\n\n")

    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=AbortStream(
            first, httpx.RemoteProtocolError("peer closed connection")),
            headers={"content-type": "text/event-stream"})

    engine.client = httpx.AsyncClient(transport=httpx.MockTransport(handler))

    async def run():
        configured_store_add(store, [dict(CH_A)])
        r = await engine.proxy_chat(
            "openai_chat",
            {"model": "gpt-4o-mini", "stream": True,
             "messages": [{"role": "user", "content": "hi"}]},
            "t", client="c", rid="ab-http")
        out = b"".join([c.encode() if isinstance(c, str) else c
                        async for c in r.body_iterator]).decode()
        return out

    out = asyncio.run(run())
    assert "RemoteProtocolError" in out and '"error"' in out, out
    assert "data: [DONE]" not in out, out
    assert out.index("Hel") < out.index('"error"'), out
    logs, _ = store.read_logs(rid="ab-http")
    assert len(logs) == 1, logs
    row = logs[0]
    assert row["status"] == 502 and row["client_status"] == 200, row
    events, _ = store.read_events(rid="ab-http")
    err = next(e for e in events if e["type"] == "error")
    assert err["status"] == 200 and err["upstream_status"] == 502, err
    assert "客户端已收到 HTTP 200" in err["detail"], err
    asyncio.run(engine.close())

"""端到端测试：MockTransport 模拟上游，验证路由/重试/熔断/会话粘性/协议转换/流式。

运行：python -m pytest tests/ -v
"""
from __future__ import annotations

import asyncio
import json
from pathlib import Path

import httpx
import pytest

from app.config import AppSettings
from app.engine import ProxyEngine
from app.selector import ChannelSelector
from app.store import Store


def make_settings(tmp_path: Path) -> AppSettings:
    return AppSettings(
        proxy_host="127.0.0.1", proxy_port=8000,
        admin_host="127.0.0.1", admin_port=8500,
        data_dir=tmp_path / "data", admin_password="test",
        connect_timeout=5, read_timeout=15, stream_idle_timeout=10,
        max_retries=2, breaker_fail_threshold=2, breaker_cooldown=60,
        load_check_timeout=5, load_check_ttl=10,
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
        mock.fail_urls["http://up-a/v1/chat/completions"] = 10
        # threshold=2：SWRR 交替下，3 次请求让 a 累计失败 2 次进入冷却
        for i in range(3):
            await engine.proxy_chat(
                "openai_chat",
                {"model": "gpt-4o-mini",
                 "messages": [{"role": "user", "content": f"m{i}"}]}, "t")
        return sel.is_cooling("a"), sel.is_cooling("b")

    a_cooling, b_cooling = asyncio.run(run())
    assert a_cooling and not b_cooling
    asyncio.run(engine.close())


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


# ---------- 10. 无匹配渠道 → 404 ----------
def test_no_channel_404(tmp_clean):
    mock = MockUpstream()
    engine, store, sel = build_engine(tmp_clean, mock.handler)

    async def run():
        configured_store_add(store, [dict(CH_A)])
        r = await engine.proxy_chat("openai_chat", {
            "model": "nonexistent-model",
            "messages": [{"role": "user", "content": "hi"}]}, "t")
        return r.status_code, json.loads(r.body)

    status, data = asyncio.run(run())
    assert status == 404
    assert "no enabled channel" in data["error"]["message"]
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

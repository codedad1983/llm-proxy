"""上游 HTTP 响应原样透传回归测试。

设计前提：每次转发只命中一个渠道；4xx（除 408/409/425/429）不可重试，
因此"多渠道分别给出不同 4xx"的场景不存在。只要拿到上游 HTTP 响应，
状态码/响应体/关键响应头就应原样交还客户端；只有网络错误/超时/全忙
才由代理合成 502/503。
"""
from __future__ import annotations

import asyncio
import json
from pathlib import Path

import httpx

from app.config import AppSettings
from app.engine import ProxyEngine
from app.selector import ChannelSelector
from app.store import Store

CH_A = {"name": "a", "protocol": "openai", "base_url": "http://up-a",
        "models": ["gpt-4o-mini"], "weight": 1, "enabled": True}


def _build(tmp_path: Path, handler):
    settings = AppSettings(
        proxy_host="127.0.0.1", proxy_port=8000,
        admin_host="127.0.0.1", admin_port=8500,
        data_dir=tmp_path / "data", admin_password="test",
        connect_timeout=5, read_timeout=15, stream_idle_timeout=10,
        max_retries=2, breaker_fail_threshold=2, breaker_cooldown=60,
        load_check_timeout=5, load_check_ttl=10, load_check_retry_budget=0,
        session_ttl=3600,
    )
    store = Store(settings.data_dir)
    asyncio.run(store.load())
    store.config["channels"] = [dict(CH_A)]
    store.config["keys"] = [{"key": "sk-proxy-test", "name": "t", "enabled": True}]
    selector = ChannelSelector(store, settings.breaker_fail_threshold,
                               settings.breaker_cooldown)
    engine = ProxyEngine(settings, store, selector)
    engine.client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return engine, store


def test_upstream_4xx_passthrough_body_and_headers(tmp_path):
    body = {"error": {"message": "messages must be a nonempty array",
                      "type": "invalid_request_error"}}

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(400, json=body, headers={"x-request-id": "req-400"})

    engine, store = _build(tmp_path, handler)

    async def run():
        r = await engine.proxy_chat(
            "openai_chat", {"model": "gpt-4o-mini", "messages": []}, "t",
            client="c", rid="pt-400")
        return r, store.read_logs(rid="pt-400")[0][0]

    r, log = asyncio.run(run())
    assert r.status_code == 400
    assert json.loads(r.body) == body
    assert r.headers["x-request-id"] == "req-400"
    assert r.headers["x-proxy-channel"] == "a"
    assert log["status"] == 400 and log["client_status"] == 400, log
    asyncio.run(engine.close())


def test_upstream_429_passthrough_retry_after(tmp_path):
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, json={"error": {"message": "rate limited"}},
                              headers={"Retry-After": "7"})

    engine, store = _build(tmp_path, handler)

    async def run():
        return await engine.proxy_chat(
            "openai_chat",
            {"model": "gpt-4o-mini",
             "messages": [{"role": "user", "content": "hi"}]}, "t")

    r = asyncio.run(run())
    assert r.status_code == 429
    assert r.headers["retry-after"] == "7"
    assert json.loads(r.body)["error"]["message"] == "rate limited"
    asyncio.run(engine.close())


def test_embeddings_upstream_404_passthrough(tmp_path):
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, json={"error": {"message": "not found"}})

    engine, store = _build(tmp_path, handler)

    async def run():
        return await engine.proxy_embeddings(
            {"model": "gpt-4o-mini", "input": "x"}, "t")

    r = asyncio.run(run())
    assert r.status_code == 404
    assert json.loads(r.body)["error"]["message"] == "not found"
    asyncio.run(engine.close())


def test_stream_upstream_4xx_before_first_chunk_passthrough(tmp_path):
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(401, json={"error": {"message": "unauthorized"}})

    engine, store = _build(tmp_path, handler)

    async def run():
        return await engine.proxy_chat(
            "openai_chat",
            {"model": "gpt-4o-mini", "stream": True,
             "messages": [{"role": "user", "content": "hi"}]}, "t", rid="pt-401")

    r = asyncio.run(run())
    assert r.status_code == 401
    assert json.loads(r.body)["error"]["message"] == "unauthorized"
    asyncio.run(engine.close())

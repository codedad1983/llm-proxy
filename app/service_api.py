"""服务端口（数据面）：/v1/* 代理 API + 虚拟 Key 认证；/cluster/config 配置同步。

同步接口不走虚拟 Key，单独用 LLM_PROXY_CLUSTER_SYNC_TOKEN 鉴权。
"""
from __future__ import annotations

import asyncio
import copy
import json
import re
import time
import uuid

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from .cluster_sync import check_sync_token, validate_config
from .config import AppSettings
from .engine import ProxyEngine
from .store import Store


def create_service_app(engine: ProxyEngine, store: Store,
                       settings: AppSettings | None = None) -> FastAPI:
    app = FastAPI(title="LLM Proxy (data plane)", docs_url=None, redoc_url=None)
    sync_token = settings.cluster_sync_token if settings else ""

    # 配置热加载 + 客户端连接/断开可观测性：
    # - rid 在此生成并写入 request.state，请求日志与事件日志共用，串起一次调用
    # - 流式中途断开由 engine 的 wrapped() 捕获（SSE body 在 middleware 返回后消费）
    @app.middleware("http")
    async def reload_config(request: Request, call_next):
        store.reload_config_if_changed()
        if request.url.path.startswith("/health"):
            return await call_next(request)

        import logging
        elog = logging.getLogger("llm-proxy.connections")
        rid = uuid.uuid4().hex[:12]
        request.state.rid = rid
        peer = (f"{request.client.host}:{request.client.port}"
                if request.client else "-")
        request.state.client = peer
        ua = request.headers.get("user-agent", "")[:120]
        t0 = time.time()
        store.append_event_sync({
            "ts": time.strftime("%Y-%m-%dT%H:%M:%S"), "type": "connect",
            "rid": rid, "client": peer, "method": request.method,
            "path": request.url.path, "user_agent": ua,
        })
        elog.info("rid=%s connect client=%s %s %s ua=%r",
                  rid, peer, request.method, request.url.path, ua)
        try:
            resp = await call_next(request)
        except asyncio.CancelledError:
            store.append_event_sync({
                "ts": time.strftime("%Y-%m-%dT%H:%M:%S"), "type": "disconnect",
                "rid": rid, "client": peer, "method": request.method,
                "path": request.url.path,
                "detail": f"客户端取消请求 ({int((time.time() - t0) * 1000)}ms)",
            })
            elog.warning("rid=%s disconnect client=%s %s %s (cancelled, %dms)",
                         rid, peer, request.method, request.url.path,
                         int((time.time() - t0) * 1000))
            raise
        except Exception as e:  # noqa: BLE001 事件日志不能改变原有错误传播
            store.append_event_sync({
                "ts": time.strftime("%Y-%m-%dT%H:%M:%S"), "type": "error",
                "rid": rid, "client": peer, "method": request.method,
                "path": request.url.path, "detail": str(e)[:200],
            })
            elog.warning("rid=%s error client=%s %s: %s", rid, peer,
                         request.url.path, str(e)[:200])
            raise
        # 非 2xx（502/503 等）也是一次失败：事件面板此前只有 connect/done，
        # 看不到失败原因，必须补 error 事件，取客户端响应体里的同一句文案。
        if resp.status_code >= 500:
            # BaseHTTPMiddleware 会把响应包成流式，.body 不可读；直接取同 rid
            # 的请求日志。必须只用 client_error（客户端实际看到的文案）：
            # 顶层 error 可能含「| 探测明细: …」等内部排障信息，连接事件
            # 面板不应暴露负载探测过程。
            rows, _ = store.read_logs(rid=rid, limit=1)
            row = rows[0] if rows else {}
            detail = (row.get("client_error")
                      or (row.get("error") or "").split(" | 探测明细:", 1)[0]
                      or f"HTTP {resp.status_code}")[:300]
            # 即使日志来自旧版本，也把事件面板里的探测附注剥掉
            detail = re.sub(r"\s*\(load-check skipped: [^)]*\)", "", detail)
            detail = re.sub(r"\s*\(load check not passed: [^)]*\)", "", detail)
            store.append_event_sync({
                "ts": time.strftime("%Y-%m-%dT%H:%M:%S"), "type": "error",
                "rid": rid, "client": peer, "method": request.method,
                "path": request.url.path, "status": resp.status_code,
                "detail": detail,
            })
            elog.warning("rid=%s error client=%s %s status=%s: %s", rid, peer,
                         request.url.path, resp.status_code, detail)
        store.append_event_sync({
            "ts": time.strftime("%Y-%m-%dT%H:%M:%S"), "type": "done",
            "rid": rid, "client": peer, "method": request.method,
            "path": request.url.path, "status": resp.status_code,
            "ms": int((time.time() - t0) * 1000),
        })
        elog.info("rid=%s done client=%s status=%s %dms",
                  rid, peer, resp.status_code, int((time.time() - t0) * 1000))
        return resp

    def ctx(request: Request) -> tuple[str, str]:
        """取 middleware 注入的客户端地址与 rid（兼容测试直调）。"""
        return (getattr(request.state, "client", "") or "",
                getattr(request.state, "rid", "") or "")

    def invalid(message: str) -> JSONResponse:
        """统一的客户端请求体错误：400 + OpenAI 风格 error 体。"""
        return JSONResponse(
            {"error": {"message": message, "type": "invalid_request_error"}},
            status_code=400)

    async def parse_body(request: Request) -> tuple[dict | None, JSONResponse | None]:
        """解析并校验 JSON 请求体，非法 JSON / 字段类型错误返回 400。

        只校验代理转发必需的顶层字段类型，不限制具体取值：
        - 顶层必须是 object
        - model 若有必须是字符串（否则被当未知模型兜底，掩盖客户端错误）
        - messages 若有必须是数组，且元素为 object（否则 chain_hashes 崩溃 500）
        - stream 若有必须是 bool
        """
        try:
            body = await request.json()
        except (json.JSONDecodeError, UnicodeDecodeError, ValueError):
            return None, invalid("invalid JSON in request body")
        if not isinstance(body, dict):
            return None, invalid("request body must be a JSON object")
        if "model" in body and body["model"] is not None \
                and not isinstance(body["model"], str):
            return None, invalid("model must be a string")
        if "messages" in body and body["messages"] is not None:
            msgs = body["messages"]
            if not isinstance(msgs, list):
                return None, invalid("messages must be a list")
            if any(not isinstance(m, dict) for m in msgs):
                return None, invalid("each message must be an object")
        if "stream" in body and not isinstance(body["stream"], bool):
            return None, invalid("stream must be a boolean")
        return body, None

    def auth(request: Request) -> tuple[str, JSONResponse | None]:
        """校验虚拟 Key，返回 (key_name, error)。"""
        api_key = ""
        authz = request.headers.get("authorization", "")
        if authz.lower().startswith("bearer "):
            api_key = authz[7:].strip()
        if not api_key:
            api_key = request.headers.get("x-api-key", "").strip()
        if not api_key:
            return "", JSONResponse(
                {"error": {"message": "missing API key", "type": "auth_error",
                           "code": "missing_key"}}, status_code=401)
        for k in store.config.get("keys", []):
            if k.get("key") == api_key:
                if not k.get("enabled", True):
                    return "", JSONResponse(
                        {"error": {"message": "key revoked", "type": "auth_error",
                                   "code": "key_revoked"}}, status_code=403)
                return k.get("name", "key"), None
        return "", JSONResponse(
            {"error": {"message": "invalid API key", "type": "auth_error",
                       "code": "invalid_key"}}, status_code=401)

    @app.get("/health")
    async def health():
        return {"status": "ok"}

    @app.get("/v1/models")
    async def models(request: Request):
        _, err = auth(request)
        if err:
            return err
        return await engine.proxy_models()

    @app.post("/v1/chat/completions")
    async def chat_completions(request: Request):
        key_name, err = auth(request)
        if err:
            return err
        body, err = await parse_body(request)
        if err:
            return err
        return await engine.proxy_chat("openai_chat", body, key_name,
                                   client=ctx(request)[0], rid=ctx(request)[1])

    @app.post("/v1/messages")
    async def messages(request: Request):
        key_name, err = auth(request)
        if err:
            return err
        body, err = await parse_body(request)
        if err:
            return err
        return await engine.proxy_chat("anthropic_messages", body, key_name,
                                   client=ctx(request)[0], rid=ctx(request)[1])

    @app.post("/v1/messages/count_tokens")
    async def count_tokens(request: Request):
        key_name, err = auth(request)
        if err:
            return err
        body, err = await parse_body(request)
        if err:
            return err
        return await engine.count_tokens(body, key_name)

    @app.post("/v1/responses")
    async def responses(request: Request):
        key_name, err = auth(request)
        if err:
            return err
        body, err = await parse_body(request)
        if err:
            return err
        return await engine.proxy_chat("openai_responses", body, key_name,
                                   client=ctx(request)[0], rid=ctx(request)[1])

    @app.post("/v1/embeddings")
    async def embeddings(request: Request):
        key_name, err = auth(request)
        if err:
            return err
        body, err = await parse_body(request)
        if err:
            return err
        return await engine.proxy_embeddings(body, key_name,
                                         client=ctx(request)[0], rid=ctx(request)[1])

    # ---------- 跨实例配置同步（Bearer LLM_PROXY_CLUSTER_SYNC_TOKEN） ----------
    def sync_guard(request: Request) -> JSONResponse | None:
        ok, status, code = check_sync_token(
            sync_token, request.headers.get("authorization", ""),
            request.headers.get("x-cluster-token", ""))
        if ok:
            return None
        messages = {"sync_disabled": "本实例未启用配置同步（未设置 LLM_PROXY_CLUSTER_SYNC_TOKEN）",
                    "missing_token": "缺少同步令牌", "invalid_token": "同步令牌错误"}
        return JSONResponse({"error": {"message": messages[code], "type": "auth_error",
                                       "code": code}}, status_code=status)

    @app.get("/cluster/config")
    async def get_config(request: Request):
        err = sync_guard(request)
        if err:
            return err
        return {"ok": True, "config": copy.deepcopy(store.config), "saved_at": time.time()}

    @app.put("/cluster/config")
    async def put_config(request: Request):
        err = sync_guard(request)
        if err:
            return err
        try:
            data = await request.json()
        except Exception:  # noqa: BLE001
            return JSONResponse({"error": {"message": "invalid JSON", "type": "invalid_request_error"}},
                                status_code=400)
        problem = validate_config(data)
        if problem:
            return JSONResponse({"error": {"message": problem, "type": "invalid_request_error"}},
                                status_code=400)
        await store.replace_config(data)
        return {"ok": True, "saved_at": time.time(),
                "channels": len(data.get("channels", []))}

    return app

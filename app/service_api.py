"""服务端口（数据面）：/v1/* 代理 API + 虚拟 Key 认证；/cluster/config 配置同步。

同步接口不走虚拟 Key，单独用 CLUSTER_SYNC_TOKEN 鉴权。
本地工作模式（LOCAL_MODE）下跳过虚拟 Key 认证，且不注册 /cluster/config。
"""
from __future__ import annotations

import copy
import time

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
    local_mode = bool(settings and settings.local_mode)

    # 配置热加载：手工改 config.yaml 后，代理路由下一次请求即生效
    @app.middleware("http")
    async def reload_config(request: Request, call_next):
        store.reload_config_if_changed()
        return await call_next(request)

    def auth(request: Request) -> tuple[str, JSONResponse | None]:
        """校验虚拟 Key，返回 (key_name, error)；本地模式直接放行。"""
        if local_mode:
            return "local", None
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
        body = await request.json()
        return await engine.proxy_chat("openai_chat", body, key_name)

    @app.post("/v1/messages")
    async def messages(request: Request):
        key_name, err = auth(request)
        if err:
            return err
        body = await request.json()
        return await engine.proxy_chat("anthropic_messages", body, key_name)

    @app.post("/v1/messages/count_tokens")
    async def count_tokens(request: Request):
        key_name, err = auth(request)
        if err:
            return err
        return await engine.count_tokens(await request.json(), key_name)

    @app.post("/v1/responses")
    async def responses(request: Request):
        key_name, err = auth(request)
        if err:
            return err
        body = await request.json()
        return await engine.proxy_chat("openai_responses", body, key_name)

    @app.post("/v1/embeddings")
    async def embeddings(request: Request):
        key_name, err = auth(request)
        if err:
            return err
        return await engine.proxy_embeddings(await request.json(), key_name)

    # ---------- 跨实例配置同步（Bearer CLUSTER_SYNC_TOKEN；本地模式不提供） ----------
    if not local_mode:
        def sync_guard(request: Request) -> JSONResponse | None:
            ok, status, code = check_sync_token(
                sync_token, request.headers.get("authorization", ""),
                request.headers.get("x-cluster-token", ""))
            if ok:
                return None
            messages = {"sync_disabled": "本实例未启用配置同步（未设置 CLUSTER_SYNC_TOKEN）",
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

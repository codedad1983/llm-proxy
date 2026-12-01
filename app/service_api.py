"""服务端口（数据面）：/v1/* 代理 API + 虚拟 Key 认证。

本端口不存在任何管理路由。
"""
from __future__ import annotations

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from .engine import ProxyEngine
from .store import Store


def create_service_app(engine: ProxyEngine, store: Store) -> FastAPI:
    app = FastAPI(title="LLM Proxy (data plane)", docs_url=None, redoc_url=None)

    # 配置热加载：手工改 config.yaml 后，代理路由下一次请求即生效
    @app.middleware("http")
    async def reload_config(request: Request, call_next):
        store.reload_config_if_changed()
        return await call_next(request)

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

    return app

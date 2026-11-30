"""管理端口（管理面）：WebUI + 管理 API（渠道 CRUD、Key 管理、日志、Playground）。

访问保护：ADMIN_PASSWORD 环境变量；未设置则仅允许无口令访问（本机绑定）。
"""
from __future__ import annotations

import secrets
import time
from pathlib import Path

import httpx
import yaml
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse

from .config import AppSettings
from .loadcheck import LoadChecker
from .selector import ChannelSelector
from .store import Store

PROTOCOLS = ("openai", "anthropic", "gemini", "ollama")

VALIDATOR_NOTES = """\
# 渠道配置由 WebUI 写回，手工编辑请保持 YAML 合法。
"""


def create_admin_app(settings: AppSettings, store: Store, selector: ChannelSelector) -> FastAPI:
    app = FastAPI(title="LLM Proxy (admin)", docs_url=None, redoc_url=None)

    # ---------- 口令校验 ----------
    def check_auth(request: Request) -> bool:
        pwd = settings.admin_password
        if not pwd:
            return True  # 未设口令：依赖 127.0.0.1 绑定
        got = request.headers.get("x-admin-password", "")
        if not got:
            authz = request.headers.get("authorization", "")
            if authz.lower().startswith("bearer "):
                got = authz[7:].strip()
        return secrets.compare_digest(got, pwd)

    async def guard(request: Request):
        if not check_auth(request):
            return JSONResponse({"error": "unauthorized"}, status_code=401)
        return None

    # ---------- WebUI ----------
    @app.get("/", response_class=HTMLResponse)
    async def index():
        html_path = Path(__file__).parent / "webui.html"
        return HTMLResponse(html_path.read_text(encoding="utf-8"))

    # ---------- 渠道 CRUD ----------
    @app.get("/api/channels")
    async def list_channels(request: Request):
        r = await guard(request)
        if r:
            return r
        out = []
        now = time.time()
        for c in store.config.get("channels", []):
            cc = dict(c)
            if cc.get("api_key"):
                cc["api_key_masked"] = cc["api_key"][:6] + "…" + cc["api_key"][-4:] \
                    if len(cc["api_key"]) > 12 else "***"
                cc.pop("api_key")
            b = store.state.get("breakers", {}).get(c["name"], {})
            cc["cooling"] = now < b.get("cooldown_until", 0)
            out.append(cc)
        return {"channels": out, "defaults": store.config.get("defaults", {})}

    @app.post("/api/channels")
    async def add_channel(request: Request):
        r = await guard(request)
        if r:
            return r
        body = await request.json()
        err = _validate_channel(body)
        if err:
            return JSONResponse({"error": err}, status_code=400)
        chans = store.config.setdefault("channels", [])
        if any(c.get("name") == body["name"] for c in chans):
            return JSONResponse({"error": f"渠道名重复: {body['name']}"}, status_code=400)
        try:
            new = _clean_channel(body)
        except ValueError as e:
            return JSONResponse({"error": str(e)}, status_code=400)
        chans.append(new)
        await store.save_config()
        return {"ok": True}

    @app.put("/api/channels/{name}")
    async def update_channel(name: str, request: Request):
        r = await guard(request)
        if r:
            return r
        body = await request.json()
        body["name"] = name
        err = _validate_channel(body)
        if err:
            return JSONResponse({"error": err}, status_code=400)
        chans = store.config.setdefault("channels", [])
        for i, c in enumerate(chans):
            if c.get("name") == name:
                try:
                    new = _clean_channel(body)
                except ValueError as e:
                    return JSONResponse({"error": str(e)}, status_code=400)
                # 部分更新保留未提交字段：api_key / timeout / load_check
                if "api_key" not in body and c.get("api_key"):
                    new["api_key"] = c["api_key"]
                if "timeout" not in body and c.get("timeout"):
                    new["timeout"] = c["timeout"]
                if "load_check" not in body and c.get("load_check"):
                    new["load_check"] = c["load_check"]
                chans[i] = new
                await store.save_config()
                return {"ok": True}
        return JSONResponse({"error": "渠道不存在"}, status_code=404)

    @app.delete("/api/channels/{name}")
    async def delete_channel(name: str, request: Request):
        r = await guard(request)
        if r:
            return r
        chans = store.config.get("channels", [])
        store.config["channels"] = [c for c in chans if c.get("name") != name]
        await store.save_config()
        return {"ok": True}

    @app.post("/api/channels/{name}/test")
    async def test_channel(name: str, request: Request):
        r = await guard(request)
        if r:
            return r
        ch = selector.get_channel(name)
        if not ch:
            return JSONResponse({"error": "渠道不存在"}, status_code=404)
        from .adapters import get_adapter
        adapter = get_adapter(ch.get("protocol", "openai"))
        t0 = time.time()
        async with httpx.AsyncClient(timeout=20) as client:
            try:
                spec = adapter.models_request(ch)
                resp = await client.request(spec.method, spec.url, headers=spec.headers,
                                            timeout=20)
                ms = int((time.time() - t0) * 1000)
                if resp.status_code >= 400:
                    return {"ok": False, "ms": ms,
                            "message": f"HTTP {resp.status_code}: {resp.text[:200]}"}
                names = adapter.parse_models_response(resp.json())
                return {"ok": True, "ms": ms, "models": names[:50]}
            except Exception as e:  # noqa: BLE001
                ms = int((time.time() - t0) * 1000)
                return {"ok": False, "ms": ms, "message": str(e)[:200]}

    @app.post("/api/channels/{name}/loadcheck")
    async def test_loadcheck(name: str, request: Request):
        """立即执行一次负载探测（绕过缓存），验证 url + 正则配置。"""
        r = await guard(request)
        if r:
            return r
        ch = selector.get_channel(name)
        if not ch:
            return JSONResponse({"error": "渠道不存在"}, status_code=404)
        if not LoadChecker.enabled(ch):
            return JSONResponse({"error": "该渠道未配置 load_check（需 url + regex）"},
                                status_code=400)
        async with httpx.AsyncClient(timeout=settings.load_check_timeout) as client:
            checker = LoadChecker(lambda: client,
                                  settings.load_check_timeout, settings.load_check_ttl)
            t0 = time.time()
            ok, detail = await checker.check(ch)
            ms = int((time.time() - t0) * 1000)
        return {"ok": ok, "ms": ms,
                "message": "正则匹配，放行" if ok else detail,
                "load_check": ch.get("load_check")}

    # ---------- 虚拟 Key 管理 ----------
    @app.get("/api/keys")
    async def list_keys(request: Request):
        r = await guard(request)
        if r:
            return r
        stats = _key_stats(store)
        out = []
        for k in store.config.get("keys", []):
            kk = dict(k)
            key = kk.pop("key", "")
            kk["key_masked"] = key[:10] + "…" + key[-4:] if len(key) > 16 else "***"
            st = stats.get(k.get("name", ""), {})
            kk["calls"] = st.get("calls", 0)
            kk["tokens"] = st.get("tokens", 0)
            out.append(kk)
        return {"keys": out}

    @app.post("/api/keys")
    async def add_key(request: Request):
        r = await guard(request)
        if r:
            return r
        body = await request.json()
        name = (body.get("name") or "").strip()
        if not name:
            return JSONResponse({"error": "name 必填"}, status_code=400)
        keys = store.config.setdefault("keys", [])
        if any(k.get("name") == name for k in keys):
            return JSONResponse({"error": "Key 名称重复"}, status_code=400)
        new_key = "sk-proxy-" + secrets.token_urlsafe(32)
        keys.append({"key": new_key, "name": name,
                     "note": body.get("note", ""), "enabled": True})
        await store.save_config()
        # 完整 key 仅生成时返回一次
        return {"ok": True, "key": new_key}

    @app.put("/api/keys/{name}")
    async def update_key(name: str, request: Request):
        r = await guard(request)
        if r:
            return r
        body = await request.json()
        for k in store.config.get("keys", []):
            if k.get("name") == name:
                if "enabled" in body:
                    k["enabled"] = bool(body["enabled"])
                if "note" in body:
                    k["note"] = body["note"]
                await store.save_config()
                return {"ok": True}
        return JSONResponse({"error": "Key 不存在"}, status_code=404)

    @app.delete("/api/keys/{name}")
    async def delete_key(name: str, request: Request):
        r = await guard(request)
        if r:
            return r
        store.config["keys"] = [k for k in store.config.get("keys", [])
                                if k.get("name") != name]
        await store.save_config()
        return {"ok": True}

    # ---------- 日志 ----------
    @app.get("/api/logs")
    async def get_logs(request: Request):
        r = await guard(request)
        if r:
            return r
        q = request.query_params
        page, total = store.read_logs(
            date=q.get("date"), limit=min(int(q.get("limit", 50)), 500),
            offset=int(q.get("offset", 0)), channel=q.get("channel"),
            key=q.get("key"), status=q.get("status"), since=q.get("since"))
        return {"logs": page, "total": total, "dates": store.list_log_dates()}

    @app.delete("/api/logs")
    async def clear_logs(request: Request):
        r = await guard(request)
        if r:
            return r
        n = store.clear_logs()
        return {"ok": True, "cleared_files": n}

    # ---------- 渠道健康状态 ----------
    @app.get("/api/status")
    async def status(request: Request):
        r = await guard(request)
        if r:
            return r
        now = time.time()
        breakers = {}
        for name, b in store.state.get("breakers", {}).items():
            breakers[name] = {"fails": b.get("fails", 0),
                              "cooling": now < b.get("cooldown_until", 0),
                              "cooldown_left": max(0, b.get("cooldown_until", 0) - now)}
        return {"breakers": breakers,
                "channels": len(selector.all_channels()),
                "sessions": len(store.sessions.get("sessions", {}))}

    # ---------- Playground：转发到本机服务端口 ----------
    @app.post("/api/playground")
    async def playground(request: Request):
        r = await guard(request)
        if r:
            return r
        body = await request.json()
        endpoint = body.pop("endpoint", "openai_chat")
        key_name = body.pop("key", "")
        path = {"openai_chat": "/v1/chat/completions",
                "anthropic_messages": "/v1/messages",
                "openai_responses": "/v1/responses"}[endpoint]
        url = f"http://127.0.0.1:{settings.proxy_port}{path}"
        headers = {"Content-Type": "application/json"}
        for k in store.config.get("keys", []):
            if k.get("name") == key_name and k.get("enabled", True):
                headers["Authorization"] = f"Bearer {k['key']}"
                break
        stream = bool(body.get("stream"))
        async with httpx.AsyncClient(timeout=httpx.Timeout(
                connect=10, read=600, write=30, pool=30)) as client:
            if not stream:
                try:
                    resp = await client.post(url, json=body, headers=headers)
                    return JSONResponse({"stream": False, "status": resp.status_code,
                                         "data": resp.json() if resp.status_code < 500
                                         else {"raw": resp.text[:500]}})
                except httpx.HTTPError as e:
                    return JSONResponse({"stream": False, "status": 0,
                                         "data": {"raw": f"proxy 服务端口不可达: {e}"}})
            # 流式：透传 SSE
            async def relay():
                try:
                    async with client.stream("POST", url, json=body, headers=headers) as resp:
                        async for chunk in resp.aiter_text():
                            yield chunk
                except httpx.HTTPError as e:
                    yield f"data: {yaml.safe_dump({'error': str(e)})}\n\n"
            from fastapi.responses import StreamingResponse
            return StreamingResponse(relay(), media_type="text/event-stream")

    return app


def _validate_channel(body: dict) -> str | None:
    if not (body.get("name") or "").strip():
        return "name 必填"
    if body.get("protocol") not in PROTOCOLS:
        return f"protocol 必须是 {'/'.join(PROTOCOLS)}"
    if not (body.get("base_url") or "").strip():
        return "base_url 必填"
    models = body.get("models")
    if not isinstance(models, list) or not models:
        return "models 至少填一项（支持通配符，如 claude-*）"
    return None


def _clean_channel(body: dict) -> dict:
    out: dict = {
        "name": body["name"].strip(),
        "protocol": body["protocol"],
        "base_url": body["base_url"].strip(),
        "models": [str(m).strip() for m in body["models"] if str(m).strip()],
        "weight": max(1, int(body.get("weight", 1))),
        "enabled": bool(body.get("enabled", True)),
    }
    if body.get("api_key"):
        out["api_key"] = body["api_key"].strip()
    if isinstance(body.get("timeout"), dict) and body["timeout"]:
        out["timeout"] = {k: float(v) for k, v in body["timeout"].items()
                          if k in ("connect_timeout", "read_timeout", "stream_idle_timeout")}
    lc = body.get("load_check")
    if isinstance(lc, dict) and (lc.get("url") or lc.get("regex")):
        clean: dict = {}
        if lc.get("url"):
            clean["url"] = str(lc["url"]).strip()
        if lc.get("regex"):
            import re
            try:
                re.compile(lc["regex"])
            except re.error as e:
                raise ValueError(f"load_check.regex 非法正则: {e}")
            clean["regex"] = lc["regex"]
        for k in ("timeout", "ttl"):
            if lc.get(k) is not None and str(lc[k]) != "":
                clean[k] = float(lc[k])
        out["load_check"] = clean
    return out


def _key_stats(store: Store) -> dict:
    """从当天日志聚合每个 Key 的调用量与 token 用量。"""
    stats: dict[str, dict] = {}
    p = store.log_path_today()
    if not p.exists():
        return stats
    import json

    for line in p.read_text(encoding="utf-8").splitlines():
        try:
            r = json.loads(line)
        except json.JSONDecodeError:
            continue
        k = r.get("key") or ""
        s = stats.setdefault(k, {"calls": 0, "tokens": 0})
        s["calls"] += 1
        u = r.get("usage") or {}
        s["tokens"] += u.get("total_tokens", 0)
    return stats

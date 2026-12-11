"""管理端口（管理面）：WebUI + 管理 API（渠道 CRUD、Key 管理、日志、Playground）。

访问保护：LLM_PROXY_ADMIN_PASSWORD 环境变量；未设置则仅允许无口令访问（本机绑定）。
"""
from __future__ import annotations

import copy
import secrets
import time
from pathlib import Path

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from .cluster_sync import (check_sync_token, normalize_addr, peer_addr,
                           peer_url, validate_config)
from .config import AppSettings
from .engine import _sse_error
from .loadcheck import LoadChecker
from .selector import ChannelSelector
from .store import Store

PROTOCOLS = ("openai", "anthropic", "gemini", "ollama")

VALIDATOR_NOTES = """\
# 渠道配置由 WebUI 写回，手工编辑请保持 YAML 合法。
"""


def create_admin_app(settings: AppSettings, store: Store, selector: ChannelSelector) -> FastAPI:
    app = FastAPI(title="LLM Proxy (admin)", docs_url=None, redoc_url=None)

    # 前端外部依赖（Tailwind / Alpine）已随项目内置，离线可用，不访问公网 CDN
    _static = Path(__file__).parent / "static"
    if _static.is_dir():
        app.mount("/static", StaticFiles(directory=str(_static)), name="static")

    # 每个请求前探测 config.yaml 是否被外部手工修改，保证页面与接口读到最新值
    @app.middleware("http")
    async def reload_config(request: Request, call_next):
        store.reload_config_if_changed()
        return await call_next(request)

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
    @app.post("/api/channels/fetch-models")
    async def fetch_models(request: Request):
        """按表单草稿（尚未保存）的协议 / base_url / key 拉取上游模型列表。"""
        r = await guard(request)
        if r:
            return r
        body = await request.json()
        protocol = str(body.get("protocol") or "").strip()
        base_url = str(body.get("base_url") or "").strip()
        if protocol not in PROTOCOLS:
            return JSONResponse({"error": f"protocol 必须是 {'/'.join(PROTOCOLS)}"},
                                status_code=400)
        if not base_url:
            return JSONResponse({"error": "base_url 必填"}, status_code=400)
        ch = {"protocol": protocol, "base_url": base_url,
              "api_key": str(body.get("api_key") or "").strip()}
        # 编辑态 key 输入框留空 = 沿用已保存渠道的 key（页面只显示打码值）
        if not ch["api_key"] and body.get("name"):
            saved = selector.get_channel(str(body["name"]).strip())
            if saved and saved.get("api_key"):
                ch["api_key"] = saved["api_key"]
        ms, names, err = await _probe_models(ch)
        if err:
            return {"ok": False, "ms": ms, "message": err, "models": []}
        return {"ok": True, "ms": ms, "models": names}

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

    @app.get("/api/channels/{name}/copy")
    async def copy_channel(name: str, request: Request):
        """复制渠道用：返回完整配置（含 api_key 原值）。

        列表接口出于安全打码并移除 api_key，复制出的新渠道要沿用原 key，
        故单独提供本端点；面板本身受管理口令保护。
        """
        r = await guard(request)
        if r:
            return r
        for c in store.config.get("channels", []):
            if str(c.get("name")) == name:
                return {"channel": dict(c)}
        return JSONResponse({"error": "渠道不存在"}, status_code=404)

    @app.get("/api/models")
    async def list_models(request: Request):
        """Playground 用：汇总所有启用渠道声明的精确模型名（不探测上游）。

        通配符模型名（如 claude-*）不能直接作为请求里的 model，故不列出。
        """
        r = await guard(request)
        if r:
            return r
        seen: set[str] = set()
        models: list[dict] = []
        for c in store.config.get("channels", []):
            if not c.get("enabled", True):
                continue
            for pat in c.get("models", []) or []:
                name = str(pat).strip()
                if not name or "*" in name or "?" in name or name in seen:
                    continue
                seen.add(name)
                models.append({"id": name, "owned_by": c.get("name", "")})
        return {"models": models}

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
        ms, names, err = await _probe_models(ch)
        if err:
            return {"ok": False, "ms": ms, "message": err}
        return {"ok": True, "ms": ms, "models": names[:50]}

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
        # 负载探测事件按 rid 直接并入日志行，前端无需单独请求
        probes = store.loadchecks_by_rids([l["rid"] for l in page if l.get("rid")])
        for row in page:
            row["loadcheck_events"] = probes.get(row.get("rid", ""), [])
        return {"logs": page, "total": total, "dates": store.list_log_dates()}

    @app.get("/api/log-events")
    async def get_log_events(request: Request):
        """客户端连接/断开事件；负载探测已随 /api/logs 按 rid 融合返回。"""
        r = await guard(request)
        if r:
            return r
        q = request.query_params
        page, total = store.read_events(
            date=q.get("date"), limit=min(int(q.get("limit", 100)), 500),
            rid=q.get("rid"))
        return {"events": page, "total": total}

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
        timeout = httpx.Timeout(connect=10, read=600, write=30, pool=30)
        if not stream:
            async with _new_http_client(timeout) as client:
                try:
                    resp = await client.post(url, json=body, headers=headers)
                    # 无论 2xx/4xx/5xx 都尝试解析 JSON（503 全忙、401 认证失败等
                    # 都是带 error 字段的 JSON）；解析不出来才退回原始文本。
                    try:
                        data = resp.json()
                    except ValueError:
                        data = {"raw": resp.text[:500]}
                    return JSONResponse({"stream": False, "status": resp.status_code,
                                         "data": data})
                except httpx.HTTPError as e:
                    return JSONResponse({"stream": False, "status": 0,
                                         "data": {"raw": f"proxy 服务端口不可达: {e}"}})

        # 流式：透传 SSE。client 必须创建在生成器内部——FastAPI 是在本函数返回
        # 之后才开始消费生成器，届时若 client 由外层 async with 持有则已被关闭，
        # 表现为「HTTP 200 但响应体 0 字节」（前端点发送无任何输出）。
        async def relay():
            async with _new_http_client(timeout) as client:
                try:
                    async with client.stream("POST", url, json=body,
                                             headers=headers) as resp:
                        if resp.status_code >= 400:
                            detail = (await resp.aread()).decode("utf-8", "replace")[:800]
                            yield _sse_error(endpoint, f"HTTP {resp.status_code}: {detail}")
                            return
                        async for chunk in resp.aiter_text():
                            yield chunk
                except httpx.HTTPError as e:
                    yield _sse_error(endpoint, f"proxy 服务端口不可达: {e}")
        from fastapi.responses import StreamingResponse
        return StreamingResponse(relay(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache",
                                          "X-Accel-Buffering": "no"})

    # ---------- 集群实例与配置同步 ----------
    def cluster_cfg() -> dict:
        cl = store.config.get("cluster")
        if not isinstance(cl, dict):
            cl = {}
            store.config["cluster"] = cl
        if not isinstance(cl.get("peers"), list):
            cl["peers"] = []
        return cl

    def find_peer(name: str) -> dict | None:
        """按地址查找实例；name 参数就是 IP:PORT（兼容旧配置按 name 匹配）。"""
        for p in cluster_cfg()["peers"]:
            if isinstance(p, dict) and (peer_addr(p) == name
                                        or str(p.get("name") or "") == name):
                return p
        return None

    def clean_peer(body: dict) -> dict | None:
        """只填 IP:PORT：config.yaml 里仅记录 addr，不再冗余 name / base_url。"""
        raw = str(body.get("addr") or body.get("base_url")
                  or body.get("url") or body.get("name") or "")
        addr = normalize_addr(raw)
        if not addr:
            return None
        return {"addr": addr,
                "enabled": bool(body.get("enabled", True)),
                "note": str(body.get("note") or "").strip()}

    @app.get("/api/cluster/peers")
    async def list_peers(request: Request):
        r = await guard(request)
        if r:
            return r
        peers = [{"addr": peer_addr(p) or str(p.get("name") or ""),
                  "enabled": bool(p.get("enabled", True)),
                  "note": str(p.get("note") or "")}
                 for p in cluster_cfg()["peers"] if isinstance(p, dict)]
        return {"peers": peers,
                "sync_enabled": bool(settings.cluster_sync_token),
                "config_path": str(store.config_path)}

    @app.post("/api/cluster/peers")
    async def add_peer(request: Request):
        r = await guard(request)
        if r:
            return r
        peer = clean_peer(await request.json())
        if not peer:
            return JSONResponse({"error": "请填写实例地址（IP:PORT）"}, status_code=400)
        if find_peer(peer["addr"]):
            return JSONResponse({"error": f"实例 {peer['addr']} 已存在"}, status_code=409)
        cluster_cfg()["peers"].append(peer)
        await store.save_config()
        return {"ok": True}

    @app.put("/api/cluster/peers/{name}")
    async def update_peer(name: str, request: Request):
        r = await guard(request)
        if r:
            return r
        old = find_peer(name)
        if not old:
            return JSONResponse({"error": "实例不存在"}, status_code=404)
        peer = clean_peer(await request.json())
        if not peer:
            return JSONResponse({"error": "请填写实例地址（IP:PORT）"}, status_code=400)
        dup = find_peer(peer["addr"])
        if dup and dup is not old:
            return JSONResponse({"error": f"实例 {peer['addr']} 已存在"}, status_code=409)
        old.clear()
        old.update(peer)
        await store.save_config()
        return {"ok": True}

    @app.delete("/api/cluster/peers/{name}")
    async def delete_peer(name: str, request: Request):
        r = await guard(request)
        if r:
            return r
        peers = cluster_cfg()["peers"]
        before = len(peers)
        cluster_cfg()["peers"] = [p for p in peers
                                  if isinstance(p, dict) and not (peer_addr(p) == name
                                                                  or str(p.get("name") or "") == name)]
        if len(cluster_cfg()["peers"]) == before:
            return JSONResponse({"error": "实例不存在"}, status_code=404)
        await store.save_config()
        return {"ok": True}

    def sync_headers() -> dict[str, str]:
        return {"Authorization": f"Bearer {settings.cluster_sync_token}"}

    def sync_unavailable() -> JSONResponse | None:
        if not settings.cluster_sync_token:
            return JSONResponse({"error": "本实例未启用同步：请设置环境变量 LLM_PROXY_CLUSTER_SYNC_TOKEN"},
                                status_code=503)
        return None

    @app.post("/api/cluster/pull")
    async def pull_config(request: Request):
        r = await guard(request)
        if r:
            return r
        unavailable = sync_unavailable()
        if unavailable:
            return unavailable
        body = await request.json()
        name = str(body.get("name") or "").strip()
        peer = find_peer(name)
        if not peer:
            return JSONResponse({"error": "实例不存在"}, status_code=404)
        addr = peer_addr(peer)
        if not addr:
            return JSONResponse({"error": "实例地址无效，请填写 IP:PORT"}, status_code=400)
        url = peer_url(addr)
        try:
            async with _new_http_client(30) as client:
                resp = await client.get(url, headers=sync_headers())
        except httpx.HTTPError as e:
            return {"ok": False, "message": f"连接失败: {e}"}
        if resp.status_code != 200:
            return {"ok": False, "message": f"HTTP {resp.status_code}: {resp.text[:200]}"}
        data = resp.json().get("config")
        problem = validate_config(data)
        if problem:
            return {"ok": False, "message": f"远端配置无效: {problem}"}
        await store.replace_config(data)
        return {"ok": True, "message": f"已从 {name} 拉取并生效",
                "channels": len(data.get("channels", [])), "changed_at": time.time()}

    @app.post("/api/cluster/push")
    async def push_config(request: Request):
        r = await guard(request)
        if r:
            return r
        unavailable = sync_unavailable()
        if unavailable:
            return unavailable
        body = await request.json()
        names = body.get("names") or []
        peers = cluster_cfg()["peers"]
        targets = ([p for p in peers
                    if names and (peer_addr(p) in names
                                  or str(p.get("name") or "") in names)]
                   if names else [p for p in peers if p.get("enabled", True)])
        if not targets:
            return {"ok": False, "message": "没有可推送的启用实例", "results": []}
        payload = copy.deepcopy(store.config)
        results = []
        async with _new_http_client(30) as client:
            for p in targets:
                addr = peer_addr(p)
                name = addr or str(p.get("name", ""))
                url = peer_url(addr or str(p.get("base_url") or ""))
                try:
                    resp = await client.put(url, json=payload, headers=sync_headers())
                    ok = resp.status_code == 200
                    msg = "已同步" if ok else f"HTTP {resp.status_code}: {resp.text[:120]}"
                except httpx.HTTPError as e:
                    ok, msg = False, f"连接失败: {e}"
                results.append({"name": name, "ok": ok, "message": msg})
        return {"ok": all(x["ok"] for x in results), "results": results,
                "changed_at": time.time()}

    return app


def _new_http_client(timeout: float) -> httpx.AsyncClient:
    """独立出来便于测试注入 MockTransport。"""
    return httpx.AsyncClient(timeout=timeout)


async def _probe_models(ch: dict, timeout: float = 20
                        ) -> tuple[int, list[str], str | None]:
    """调用上游模型列表接口，返回 (耗时ms, 模型名列表, 错误信息)。"""
    from .adapters import get_adapter

    t0 = time.time()
    try:
        adapter = get_adapter(ch.get("protocol", "openai"))
        spec = adapter.models_request(ch)
        async with _new_http_client(timeout) as client:
            resp = await client.request(spec.method, spec.url, headers=spec.headers,
                                        timeout=timeout)
        ms = int((time.time() - t0) * 1000)
        if resp.status_code >= 400:
            return ms, [], f"HTTP {resp.status_code}: {resp.text[:200]}"
        try:
            data = resp.json()
        except ValueError as e:
            return ms, [], f"上游响应不是 JSON: {e}"
        names = [n for n in (str(x).strip() for x in adapter.parse_models_response(data)) if n]
        return ms, list(dict.fromkeys(names))[:500], None
    except Exception as e:  # noqa: BLE001
        return int((time.time() - t0) * 1000), [], str(e)[:200]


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

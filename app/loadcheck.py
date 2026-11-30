"""负载探测路由（load check）。

渠道可配置 load_check: {url, regex, timeout, ttl}。
会话粘性未生效时，选渠道前逐个 GET 探测接口，响应体正则匹配才放行；
全部不匹配 → 调用方返回 503 + Retry-After 使客户端等待。

- 探测结果按渠道缓存 ttl 秒（默认全局 LOAD_CHECK_TTL），避免每请求探测
- 探测失败/超时/非法正则 = 不通过（忙），不计入熔断（忙 ≠ 故障）
- url 相对 base_url 拼接，也可直接写绝对 http(s):// 地址
"""
from __future__ import annotations

import re
import time
from typing import Any, Callable

import httpx


def probe_headers(ch: dict) -> dict[str, str]:
    """探测请求附带与各协议匹配的最小认证头。"""
    key = ch.get("api_key") or ""
    h: dict[str, str] = {}
    if not key:
        return h
    p = ch.get("protocol", "openai")
    if p == "anthropic":
        h["x-api-key"] = key
        h["anthropic-version"] = "2023-06-01"
    elif p == "gemini":
        h["x-goog-api-key"] = key
    else:  # openai / ollama
        h["Authorization"] = f"Bearer {key}"
    return h


class LoadChecker:
    def __init__(self, get_client: Callable[[], httpx.AsyncClient],
                 default_timeout: float, default_ttl: float):
        self.get_client = get_client          # 延迟取引擎当前 client（测试可替换）
        self.default_timeout = default_timeout
        self.default_ttl = default_ttl
        self._cache: dict[str, tuple[float, bool, str]] = {}   # name -> (到期时刻, 通过?, 详情)
        self._patterns: dict[str, re.Pattern[str]] = {}

    @staticmethod
    def cfg(ch: dict) -> dict[str, Any]:
        return ch.get("load_check") or {}

    @classmethod
    def enabled(cls, ch: dict) -> bool:
        c = cls.cfg(ch)
        return bool(c.get("url") and c.get("regex"))

    async def check(self, ch: dict) -> tuple[bool, str]:
        """返回 (是否放行, 不通过原因)。未配置探测的渠道恒放行。"""
        c = self.cfg(ch)
        if not self.enabled(ch):
            return True, ""
        name = ch["name"]
        now = time.time()
        hit = self._cache.get(name)
        if hit and now < hit[0]:
            return hit[1], hit[2]

        url = c["url"]
        if not url.startswith(("http://", "https://")):
            url = ch["base_url"].rstrip("/") + "/" + url.lstrip("/")
        timeout = float(c.get("timeout", self.default_timeout))
        ttl = float(c.get("ttl", self.default_ttl))

        pat = self._patterns.get(c["regex"])
        if pat is None:
            try:
                pat = re.compile(c["regex"])
            except re.error as e:
                # 非法正则视为不通过，短缓存防止刷爆探测
                self._cache[name] = (time.time() + min(ttl, 5.0), False,
                                     f"invalid regex: {e}")
                return False, f"invalid regex: {e}"
            self._patterns[c["regex"]] = pat

        try:
            resp = await self.get_client().get(url, headers=probe_headers(ch),
                                               timeout=timeout)
            ok = bool(pat.search(resp.text))
            detail = "" if ok else \
                f"regex not matched (HTTP {resp.status_code}, body[:120]={resp.text[:120]!r})"
        except httpx.HTTPError as e:
            ok, detail = False, f"probe failed: {e}"

        self._cache[name] = (time.time() + ttl, ok, detail)
        return ok, detail

    def invalidate(self, name: str) -> None:
        self._cache.pop(name, None)

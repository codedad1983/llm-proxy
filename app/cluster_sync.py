"""跨实例配置同步的公共工具：令牌校验、地址拼接、配置结构校验。

数据面暴露 /cluster/config，管理面通过 config.yaml 的 cluster.peers 维护实例列表，
两端共用这里的规则，避免鉴权或校验口径不一致。
"""
from __future__ import annotations

import re
import secrets
from typing import Any

CONFIG_PATH = "/cluster/config"

# 主机:端口 —— 支持 IPv4、域名/主机名、带方括号的 IPv6
_ADDR_RE = re.compile(r"^(?:\[[0-9A-Fa-f:]+\]|[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?):(\d{1,5})$")


def normalize_addr(raw: str) -> str:
    """把用户填的 `IP:PORT` 归一成 `host:port`；非法则返回 None。

    容忍用户顺手粘贴的完整 URL（自动剥掉 scheme、路径、尾部斜杠和 /v1 后缀）。
    """
    s = (raw or "").strip()
    if not s:
        return None
    for prefix in ("http://", "https://"):
        if s.lower().startswith(prefix):
            s = s[len(prefix):]
            break
    s = s.split("/")[0].strip()
    m = _ADDR_RE.match(s)
    if not m:
        return None
    port = int(m.group(2))
    if not 1 <= port <= 65535:
        return None
    return s


def check_sync_token(token: str, authz: str = "", x_token: str = "") -> tuple[bool, int, str]:
    """校验同步令牌。返回 (通过, HTTP 状态码, 错误码)。

    本地未配置 LLM_PROXY_CLUSTER_SYNC_TOKEN 时一律拒绝，避免误把同步接口暴露出去。
    """
    if not token:
        return False, 403, "sync_disabled"
    got = ""
    if authz.lower().startswith("bearer "):
        got = authz[7:].strip()
    if not got and x_token:
        got = x_token.strip()
    if not got:
        return False, 401, "missing_token"
    if not secrets.compare_digest(got, token):
        return False, 401, "invalid_token"
    return True, 200, ""


def peer_url(raw: str) -> str:
    """把实例地址拼成同步接口 URL。

    首选 `IP:PORT`（config.yaml 中唯一记录的形态），拼成
    `http://IP:PORT/cluster/config`；解析不出地址时按历史 base_url 原样处理
    （兼容旧配置里的 `http://host:8000/v1` 写法）。
    """
    s = (raw or "").strip()
    addr = normalize_addr(s)
    if addr:
        return f"http://{addr}{CONFIG_PATH}"
    base = s.rstrip("/")
    if base.endswith("/v1"):
        base = base[:-3]
    return base + CONFIG_PATH


def peer_addr(item: Any) -> str:
    """取实例的 `IP:PORT`；旧配置（base_url / name）自动推导，取不到返回空串。"""
    if not isinstance(item, dict):
        return ""
    for key in ("addr", "base_url", "url", "name"):
        addr = normalize_addr(str(item.get(key) or ""))
        if addr:
            return addr
    return ""


def validate_config(data: Any) -> str | None:
    """结构校验：只接受能够安全落盘并热加载的完整配置。"""
    if not isinstance(data, dict):
        return "配置必须是对象"
    for key in ("channels", "keys"):
        if key in data and not isinstance(data[key], list):
            return f"{key} 必须是数组"
    cluster = data.get("cluster")
    if cluster is not None:
        if not isinstance(cluster, dict):
            return "cluster 必须是对象"
        if "peers" in cluster and not isinstance(cluster["peers"], list):
            return "cluster.peers 必须是数组"
    return None

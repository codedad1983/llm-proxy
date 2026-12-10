"""运行期环境配置：端口、绑定地址、数据目录、管理口令。

全部通过环境变量覆盖（统一 LLM_PROXY_ 前缀），便于裸 Python 直跑时零配置文件启动。
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

def _env(name: str, default: str) -> str:
    v = os.environ.get(name)
    return v if v is not None and v != "" else default


def _env_int(name: str, default: int) -> int:
    try:
        return int(_env(name, str(default)))
    except ValueError:
        return default


def _env_bool(name: str, default: bool) -> bool:
    v = _env(name, "1" if default else "0").strip().lower()
    return v in ("1", "true", "yes", "on")


@dataclass(frozen=True)
class AppSettings:
    proxy_host: str
    proxy_port: int
    admin_host: str
    admin_port: int
    data_dir: Path
    admin_password: str
    # 全局默认（渠道级可覆盖），单位秒
    connect_timeout: float
    read_timeout: float
    stream_idle_timeout: float
    max_retries: int
    # 熔断
    breaker_fail_threshold: int
    breaker_cooldown: float
    # 负载探测路由
    load_check_timeout: float
    load_check_ttl: float
    load_check_retry_budget: float  # 连接失败重试总预算（秒），0=关闭重试
    # 会话粘性表 TTL（秒）
    session_ttl: float
    # 跨实例配置同步令牌（数据面 /cluster/config 的 Bearer Token；空=禁用）
    cluster_sync_token: str = ""
    # 上游 TCP keepalive：默认开启，空闲 60s 后每 10s 探一次，3 次无响应判死
    tcp_keepalive: bool = True
    tcp_keepalive_idle: int = 60
    tcp_keepalive_interval: int = 10
    tcp_keepalive_count: int = 3


def load_settings() -> AppSettings:
    return AppSettings(
        proxy_host=_env("LLM_PROXY_HOST", "0.0.0.0"),
        proxy_port=_env_int("LLM_PROXY_PORT", 8000),
        admin_host=_env("LLM_PROXY_ADMIN_HOST", "127.0.0.1"),
        admin_port=_env_int("LLM_PROXY_ADMIN_PORT", 8500),
        data_dir=Path(_env("LLM_PROXY_DATA_DIR", "data")),
        admin_password=_env("LLM_PROXY_ADMIN_PASSWORD", ""),
        connect_timeout=float(_env("LLM_PROXY_CONNECT_TIMEOUT", "10")),
        read_timeout=float(_env("LLM_PROXY_READ_TIMEOUT", "120")),
        stream_idle_timeout=float(_env("LLM_PROXY_STREAM_IDLE_TIMEOUT", "180")),
        max_retries=int(_env("LLM_PROXY_MAX_RETRIES", "2")),
        breaker_fail_threshold=int(_env("LLM_PROXY_BREAKER_FAIL_THRESHOLD", "3")),
        breaker_cooldown=float(_env("LLM_PROXY_BREAKER_COOLDOWN", "30")),
        load_check_timeout=float(_env("LLM_PROXY_LOAD_CHECK_TIMEOUT", "5")),
        load_check_ttl=float(_env("LLM_PROXY_LOAD_CHECK_TTL", "10")),
        load_check_retry_budget=float(_env("LLM_PROXY_LOAD_CHECK_RETRY_BUDGET", "10")),
        session_ttl=float(_env("LLM_PROXY_SESSION_TTL", "86400")),
        cluster_sync_token=_env("LLM_PROXY_CLUSTER_SYNC_TOKEN", ""),
        tcp_keepalive=_env_bool("LLM_PROXY_TCP_KEEPALIVE", True),
        tcp_keepalive_idle=_env_int("LLM_PROXY_TCP_KEEPALIVE_IDLE", 60),
        tcp_keepalive_interval=_env_int("LLM_PROXY_TCP_KEEPALIVE_INTERVAL", 10),
        tcp_keepalive_count=_env_int("LLM_PROXY_TCP_KEEPALIVE_COUNT", 3),
    )

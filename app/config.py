"""运行期环境配置：端口、绑定地址、数据目录、管理口令。

全部通过环境变量覆盖，便于裸 Python 直跑时零配置文件启动。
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


def _env_bool(name: str) -> bool:
    return _env(name, "").strip().lower() in ("1", "true", "yes", "on")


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
    # 会话粘性表 TTL（秒）
    session_ttl: float
    # 跨实例配置同步令牌（数据面 /cluster/config 的 Bearer Token；空=禁用）
    cluster_sync_token: str = ""
    # 本地工作模式：跳过虚拟 Key 认证与集群同步，仅做渠道路由（桌面版单机使用）
    local_mode: bool = False


def load_settings() -> AppSettings:
    local_mode = _env_bool("LOCAL_MODE")
    return AppSettings(
        # 本地模式一律只绑回环，避免单机实例意外暴露
        proxy_host=_env("PROXY_HOST", "127.0.0.1" if local_mode else "0.0.0.0"),
        proxy_port=_env_int("PROXY_PORT", 8000),
        admin_host=_env("ADMIN_HOST", "127.0.0.1"),
        admin_port=_env_int("ADMIN_PORT", 8500),
        data_dir=Path(_env("DATA_DIR", "data")),
        # 本地模式回环绑定即安全，忽略管理口令
        admin_password="" if local_mode else _env("ADMIN_PASSWORD", ""),
        connect_timeout=float(_env("CONNECT_TIMEOUT", "10")),
        read_timeout=float(_env("READ_TIMEOUT", "120")),
        stream_idle_timeout=float(_env("STREAM_IDLE_TIMEOUT", "180")),
        max_retries=int(_env("MAX_RETRIES", "2")),
        breaker_fail_threshold=int(_env("BREAKER_FAIL_THRESHOLD", "3")),
        breaker_cooldown=float(_env("BREAKER_COOLDOWN", "30")),
        load_check_timeout=float(_env("LOAD_CHECK_TIMEOUT", "5")),
        load_check_ttl=float(_env("LOAD_CHECK_TTL", "10")),
        session_ttl=float(_env("SESSION_TTL", "86400")),
        cluster_sync_token="" if local_mode else _env("CLUSTER_SYNC_TOKEN", ""),
        local_mode=local_mode,
    )

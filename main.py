"""LLM Proxy 入口：单进程并行启动两个 uvicorn server。

  服务端口（数据面，默认 0.0.0.0:8000）  → /v1/* 代理 API
  管理端口（管理面，默认 127.0.0.1:8500） → WebUI + 管理 API

裸 Python 直跑：python main.py
本地工作模式：python main.py --local  （跳过虚拟 Key 与集群同步，仅渠道路由；等价 LOCAL_MODE=1）
环境变量：PROXY_HOST / PROXY_PORT / ADMIN_HOST / ADMIN_PORT / ADMIN_PASSWORD / DATA_DIR 等
"""
from __future__ import annotations

import asyncio
import logging
import os
import sys

import uvicorn

from app.admin_api import create_admin_app
from app.config import load_settings
from app.engine import ProxyEngine
from app.selector import ChannelSelector
from app.service_api import create_service_app
from app.store import Store

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
log = logging.getLogger("llm-proxy")


async def run() -> None:
    settings = load_settings()
    store = Store(settings.data_dir)
    await store.load()

    selector = ChannelSelector(store, settings.breaker_fail_threshold,
                               settings.breaker_cooldown)
    engine = ProxyEngine(settings, store, selector)

    service_app = create_service_app(engine, store, settings)
    admin_app = create_admin_app(settings, store, selector)

    service_cfg = uvicorn.Config(service_app, host=settings.proxy_host,
                                 port=settings.proxy_port, log_level="info",
                                 access_log=False)
    admin_cfg = uvicorn.Config(admin_app, host=settings.admin_host,
                               port=settings.admin_port, log_level="info",
                               access_log=False)
    service_srv = uvicorn.Server(service_cfg)
    admin_srv = uvicorn.Server(admin_cfg)

    if settings.local_mode:
        log.info("本地工作模式: 跳过虚拟 Key 与集群同步，仅渠道路由（端口均绑 127.0.0.1）")
    log.info("数据面(代理API): http://%s:%d", settings.proxy_host, settings.proxy_port)
    log.info("管理面(WebUI)  : http://%s:%d%s", settings.admin_host, settings.admin_port,
             "  [未设置 ADMIN_PASSWORD，依赖本机绑定]" if not settings.admin_password
             else "")
    if not settings.local_mode and not store.config.get("keys"):
        log.info("提示: 尚无虚拟 Key，请在 WebUI 的「Key 管理」中生成后再接入调用方")
    if settings.cluster_sync_token:
        log.info("跨实例配置同步: 已启用，数据面 GET/PUT /cluster/config（Bearer CLUSTER_SYNC_TOKEN）")

    try:
        await asyncio.gather(service_srv.serve(), admin_srv.serve())
    finally:
        await engine.close()


def main() -> None:
    if "--local" in sys.argv[1:]:
        os.environ["LOCAL_MODE"] = "1"
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        log.info("bye")


if __name__ == "__main__":
    sys.exit(main())

"""Independent API, storage worker and Canal CDC worker entrypoints."""

import asyncio  # 异步编程

import uvicorn  # ASGI 服务器

from offline_data_service.config import OfflineSettings
from offline_data_service.runtime import build_core

from offline_data_service.workers.handlers import OfflineHandlers

from offline_data_service.workers.runner import run_cdc_worker, run_storage_worker

# 加载进程配置
def settings() -> OfflineSettings:
    return OfflineSettings()  # type: ignore[call-arg]  # environment process config

# 启动 API 服务
def api_main() -> None:
    configured = settings()
    uvicorn.run(  # 启动 uvicorn 服务
        "offline_data_service.app:create_default_app",
        factory=True,
        host=configured.service_host,
        port=configured.service_port,
        workers=1,
    )

# 运行存储或 CDC Worker
async def run_worker(*, cdc: bool) -> None:
    configured = settings()
    core = build_core(configured)
    handlers = OfflineHandlers(session_factory=core.sessions, hot_store=core.hot)
    try:  # 下面这段可能出错, 出错交给 except 处理
        if cdc:
            await run_cdc_worker(configured, handlers)
        else:
            await run_storage_worker(configured, handlers)
    finally:  # 不管成功还是出错, 最后都执行这里
        await core.close()

# 启动存储 Worker
def worker_main() -> None:
    asyncio.run(run_worker(cdc=False))  # 启动事件循环跑这个协程: 运行存储或 CDC Worker

# 启动 Canal CDC Worker
def cdc_worker_main() -> None:
    asyncio.run(run_worker(cdc=True))  # 启动事件循环跑这个协程: 运行存储或 CDC Worker
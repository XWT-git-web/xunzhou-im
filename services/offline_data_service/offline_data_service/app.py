"""OfflineDataService HTTP API; Kafka and CDC run in separate processes."""

import time  # 时间
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Any

import httpx  # HTTP 客户端

from fastapi import Depends, FastAPI, Header, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from xunzhou.contracts import BaseResponse, ErrorCode
from xunzhou.contracts.http import (
    HistoryMessageRequest,
    OfflineMessageRequest,
)
from xunzhou.contracts.websocket import MessageResponse

from xunzhou.foundation.context import bind_request_context

from xunzhou.foundation.discovery import NacosRegistry, ServiceInstance, create_nacos_registry
from xunzhou.foundation.security import JwtCodec
from xunzhou.foundation.settings import NacosSettings

from xunzhou.foundation.telemetry import FoundationMetrics

from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import text

from starlette.middleware.base import RequestResponseEndpoint
from starlette.responses import Response

from offline_data_service.auth import AuthContext, OfflineAuthenticator, OfflineAuthError
from offline_data_service.clients import UserServiceClient
from offline_data_service.config import OfflineSettings

from offline_data_service.runtime import OfflineCore, build_core

from offline_data_service.service import MessageQueryService, OfflineError

OFFLINE_METRICS = FoundationMetrics.create(namespace="offline_data_service")

# 离线服务依赖容器
@dataclass(slots=True)  # 数据类: 自动生成构造函数等方法, 省内存
# 离线服务依赖容器
class OfflineContainer:
    settings: OfflineSettings  # 配置：离线配置
    core: OfflineCore  # 核心：离线核心
    registry: NacosRegistry  # 注册中心：Nacos注册中心
    instance: ServiceInstance  # 实例：服务实例
    http: httpx.AsyncClient  # 字段 http: 异步客户端
    auth: OfflineAuthenticator  # 鉴权：离线认证器
    messages: MessageQueryService  # 消息：消息查询服务

# 构建离线服务依赖
async def build_container(settings: OfflineSettings) -> OfflineContainer:
    core = build_core(settings)
    registry = await create_nacos_registry(
        NacosSettings(
            nacos_server_addr=settings.nacos_server_addr,
            nacos_namespace=settings.nacos_namespace,
            nacos_username=settings.nacos_username,
            nacos_password=settings.nacos_password,
            nacos_cache_dir=Path(settings.nacos_cache_dir),
            nacos_log_dir=Path(settings.nacos_log_dir),
        )
    )
    instance = ServiceInstance(
        service_name=settings.service_name,
        ip=settings.service_advertise_host,
        port=settings.service_port,
        # metadata: 3 个键的字典
        metadata={"protocol": "http", "httpPort": str(settings.service_port), "version": "0.1.0"},
    )
    await registry.register(instance)
    http = httpx.AsyncClient(timeout=httpx.Timeout(30, connect=3))
    return OfflineContainer(
        settings=settings,
        core=core,
        registry=registry,
        instance=instance,
        http=http,
        auth=OfflineAuthenticator(
            JwtCodec(settings.jwt_secret, key_encoding=settings.jwt_key_encoding),
            core.redis,
        ),
        messages=MessageQueryService(
            session_factory=core.sessions,
            hot_store=core.hot,
            user_client=UserServiceClient(registry, http),
            hot_retention_days=settings.hot_retention_days,
        ),
    )

# 创建离线服务应用
def create_app(
    container: OfflineContainer | None = None,
    *,  # 星号后面的参数只能按名字传
    settings: OfflineSettings | None = None,
) -> FastAPI:
    # 应用生命周期
    @asynccontextmanager  # 把下面的函数变成异步上下文管理器
    # 应用生命周期
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        owned = container is None  # owned: 依赖容器 是空
        active = container or await build_container(
            settings or OfflineSettings()  # type: ignore[call-arg]
        )
        app.state.container = active
        try:  # 下面这段可能出错, 出错交给 except 处理
            yield  # 交出
        finally:  # 不管成功还是出错, 最后都执行这里
            if owned:
                await active.registry.deregister(active.instance)
                await active.registry.close()
                await active.http.aclose()
                await active.core.close()

    app = FastAPI(title="XunZhouIM OfflineDataService", version="0.1.0", lifespan=lifespan)

    def active(request: Request) -> OfflineContainer:
        # 值(离线依赖容器): 请求的应用的状态的依赖容器
        value: OfflineContainer = request.app.state.container
        return value

    # 解析认证上下文
    async def auth_context(
        request: Request,
        token: Annotated[str | None, Header(alias="Access-Token")] = None,
    ) -> AuthContext:
        return await active(request).auth.authenticate(token)

    # 绑定请求上下文
    @app.middleware("http")  # 注册中间件: 每个请求都会先经过下面这个函数
    # 绑定请求上下文
    async def context_middleware(
        request: Request,
        call_next: RequestResponseEndpoint,
    ) -> Response:
        started = time.monotonic()
        outcome = "success"
        try:  # 下面这段可能出错, 出错交给 except 处理
            with bind_request_context(  # 绑定请求上下文 context, 用完自动收尾
                request_id=request.headers.get("X-Request-Id"),
                correlation_id=request.headers.get("X-Correlation-Id"),
            ) as context:
                response = await call_next(request)
                response.headers["X-Request-Id"] = context.request_id
                response.headers["X-Correlation-Id"] = context.correlation_id
                if response.status_code >= 500:
                    outcome = "error"
                return response
        except Exception:  # 任何异常都在这里接住
            outcome = "error"
            raise  # 把刚才的异常原样抛出去
        finally:  # 不管成功还是出错, 最后都执行这里
            OFFLINE_METRICS.requests.labels(  # 它加 1
                "OfflineDataService",
                "http",
                request.url.path,
                outcome,
            ).inc()  # 加 1
            OFFLINE_METRICS.request_duration.labels(  # 它记录一次 取单调时钟 - 开始时间
                "OfflineDataService",
                "http",
                request.url.path,
            ).observe(time.monotonic() - started)

    # 业务与认证错误
    @app.exception_handler(OfflineError)  # 离线错误 统一交给下面的函数处理
    @app.exception_handler(OfflineAuthError)  # 离线鉴权错误 统一交给下面的函数处理
    # 业务与认证错误
    async def application_error(
        _request: Request,
        error: OfflineError | OfflineAuthError,
    ) -> JSONResponse:
        body = BaseResponse[Any].error(error.code, message=error.message)
        return JSONResponse(status_code=200, content=body.to_wire())

    @app.exception_handler(RequestValidationError)  # 请求校验错误 统一交给下面的函数处理
    # 参数校验错误
    async def validation_error(_request: Request, error: RequestValidationError) -> JSONResponse:
        message = (
            str(error.errors()[0].get("msg", "参数校验失败")) if error.errors() else "参数校验失败"
        )
        body = BaseResponse[Any].error(ErrorCode.INVALID_PARAMETER_ERROR, message=message)
        return JSONResponse(status_code=200, content=body.to_wire())

    # 兜底错误处理: 上面两种以外的异常也回 200 和统一响应
    @app.exception_handler(Exception)  # 其余异常 统一交给下面的函数处理
    # 兜底错误处理
    async def unexpected_error(request: Request, _error: Exception) -> JSONResponse:
        if request.url.path.startswith("/health/"):
            # 探针照旧回 500, 编排工具才知道服务没就绪
            return JSONResponse(status_code=500, content={"status": "DOWN"})
        body = BaseResponse[Any].error(ErrorCode.SYSTEM_ERROR, message="系统错误")
        return JSONResponse(status_code=200, content=body.to_wire())

    # 拉取离线消息
    @app.post("/api/message/offline")  # 注册 POST 接口 /api/message/offline
    # 拉取离线消息
    async def offline(
        payload: OfflineMessageRequest,
        request: Request,
        auth: Annotated[AuthContext, Depends(auth_context)],
    ) -> BaseResponse[dict[str, list[MessageResponse]]]:
        result = await active(request).messages.offline(
            payload,
            authenticated_user_id=auth.user_id,
            access_token=auth.access_token,
            now_ms=time.time_ns() // 1_000_000,
        )
        return BaseResponse[dict[str, list[MessageResponse]]].success(result)

    # 拉取历史消息
    @app.post("/api/message/history")  # 注册 POST 接口 /api/message/history
    # 拉取历史消息
    async def history(
        payload: HistoryMessageRequest,
        request: Request,
        auth: Annotated[AuthContext, Depends(auth_context)],
    ) -> BaseResponse[list[MessageResponse]]:
        result = await active(request).messages.history(
            payload,
            authenticated_user_id=auth.user_id,
            access_token=auth.access_token,
            now_ms=time.time_ns() // 1_000_000,
        )
        return BaseResponse[list[MessageResponse]].success(result)

    # 存活检查
    @app.get("/health/live")  # 注册 GET 接口 /health/live
    # 存活检查
    async def live() -> dict[str, str]:
        return {"status": "UP"}

    # 就绪检查
    @app.get("/health/ready")  # 注册 GET 接口 /health/ready
    # 就绪检查
    async def ready(request: Request) -> dict[str, str]:
        container_value = active(request)
        async with container_value.core.sessions() as session:  # 开一个数据库会话, 用完自动关闭
            await session.scalar(text("SELECT 1"))
        if not await container_value.core.hot.ping():
            # Redis readiness failed
            raise RuntimeError("Redis readiness failed")
        return {"status": "UP"}

    # 指标导出
    @app.get("/metrics")  # 注册 GET 接口 /metrics
    # 指标导出
    async def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app

# 默认应用工厂
def create_default_app() -> FastAPI:
    return create_app()
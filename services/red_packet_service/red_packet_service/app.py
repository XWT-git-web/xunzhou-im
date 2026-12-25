"""RedPacketService HTTP API."""
# 红包服务的 HTTP 入口：鉴权、指标、路由、依赖组装、启动/关闭都在这个文件里

import asyncio  # 异步：后台任务、并发控制
import secrets  # 安全随机 / 恒定时间比较，用来防时序攻击
import time  # 时间：计时、生成指标
from collections.abc import AsyncIterator, Awaitable  # 类型：异步迭代器、可等待对象
from contextlib import asynccontextmanager  # 写 lifespan（启动/关闭）用
from pathlib import Path  # 路径：定位迁移脚本、证书之类
from typing import Annotated, TypeVar, cast  # 类型注解：依赖注入标记、泛型、强制类型

import httpx  # 异步 HTTP 客户端：调用用户服务
from fastapi import FastAPI, Header, Query, Request  # FastAPI 核心对象
from fastapi.exceptions import RequestValidationError  # 请求参数校验失败异常
from fastapi.responses import JSONResponse, Response  # 返回 JSON / 自定义响应
from xunzhou.contracts import BaseResponse, ErrorCode  # 统一响应壳、错误码

from xunzhou.contracts.http import RedPacketReceiveRequest, RedPacketSendRequest  # 发红包、领红包的请求模型

from xunzhou.foundation.context import bind_request_context  # 把 request-id 等上下文绑到当前协程

from xunzhou.foundation.discovery import NacosRegistry, ServiceInstance, create_nacos_registry  # 服务注册/发现

from xunzhou.foundation.ids import LeaseStore, SnowflakeGenerator, SnowflakeNodeLease  # 雪花ID + 节点租约

from xunzhou.foundation.security import JwtCodec, ServiceTokenCodec, TokenType  # JWT 解析、服务令牌、令牌类型
from xunzhou.foundation.settings import NacosSettings  # Nacos 配置

from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest  # 指标采集/输出

from redis.asyncio import Redis  # 异步 Redis
from sqlalchemy import text  # 原生 SQL：健康检查用

from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine  # 数据库引擎 / 会话工厂

from starlette.middleware.base import RequestResponseEndpoint  # 中间件函数的类型

from red_packet_service.clients import UserServiceClient  # 调用户服务的 HTTP 客户端

from red_packet_service.config import RedPacketSettings, redis_url_for_database  # 配置、Redis URL 拼装
from red_packet_service.errors import RedPacketError  # 业务异常
from red_packet_service.ports import UserValidationPort  # 用户校验端口
from red_packet_service.redis_store import RedPacketRedis  # 金额池、到期队列
from red_packet_service.service import RedPacketApplication  # 业务层：发/领/结算/过期

# 请求计数：operation=接口名，outcome=成功/失败
REQUESTS = Counter("red_packet_requests_total", "Red packet requests", ("operation", "outcome"))
# 请求耗时直方图：只按 operation 分，用来算 P95/P99
DURATION = Histogram("red_packet_request_duration_seconds", "Red packet duration", ("operation",))
T = TypeVar("T")  # 泛型占位符：给通用的小工具函数用

# 访问令牌鉴权：校验 JWT，并确认它是 Redis 里“当前有效”的那个 token
class Auth:
    def __init__(self, codec: JwtCodec, redis: Redis) -> None:  # 构造方法：存 JWT 解析器和 Redis
        self.codec = codec
        self.redis = redis

    # 校验 Access-Token 并返回用户 ID
    async def user(self, token: str | None) -> int:
        if not token:
            raise RedPacketError(ErrorCode.NOT_LOGIN_ERROR, "未登录")  # 压根没带 token
        try:
            claims = self.codec.decode(token)  # 验签 + 解析出 sub、token_type 等
            user_id = int(claims.sub)  # sub 里存的就是用户ID
        except ValueError as exc:
            # 签名不对、过期、格式错，都会在这里变成“令牌无效”
            raise RedPacketError(ErrorCode.TOKEN_INVALID, "令牌无效") from exc
        # 去 Redis 取这个用户“当前有效”的 access token
        # 重新登录/退出登录时这里会被覆盖，所以旧 token 会自然失效
        current = str(await self.redis.get(f"access:token:{user_id}") or "")
        if claims.token_type not in {None, TokenType.ACCESS} or not secrets.compare_digest(
            token,
            current,
        ):
            # token 必须是 access 类型（None 兼容老 token），并且要和 Redis 里存的完全一致
            # compare_digest 是恒定时间比较，避免攻击者靠响应时间一点点猜出 token
            raise RedPacketError(ErrorCode.NOT_LOGIN_ERROR, "未登录")
        return user_id
# 创建 FastAPI 应用与路由：依赖在这里 new 好，挂到 app.state 上供路由取用
def create_app(
    settings: RedPacketSettings,
    *,  # 星号后面的参数只能按名字传
    users_override: UserValidationPort | None = None,  # 测试时可以塞一个假的用户服务
) -> FastAPI:
    # 业务用的 Redis：金额池、领取记录、去重、到期队列都在这
    redis = Redis.from_url(
        redis_url_for_database(settings.redis_url, settings.redis_db),
        decode_responses=True,  # 取出来直接是字符串，不用自己 decode
        protocol=2,  # 固定 RESP2，兼容大多数 Redis 版本和代理
    )
    # 鉴权用的 Redis：access token 单独一个库，和业务数据隔开
    auth_redis = Redis.from_url(
        redis_url_for_database(settings.redis_url, settings.auth_redis_db),
        decode_responses=True,
        protocol=2,
    )
    # MySQL 异步引擎；pool_pre_ping：借连接前先探活，避免拿到已经断开的连接
    engine = create_async_engine(settings.mysql_dsn, pool_pre_ping=True)
    # 会话工厂；expire_on_commit=False：提交后对象还能读属性，不用再查一次库
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    auth = Auth(JwtCodec(settings.jwt_secret, key_encoding=settings.jwt_key_encoding), auth_redis)
    # 雪花ID生成器：机器号/数据中心号来自配置
    ids = SnowflakeGenerator(
        worker_id=settings.snowflake_worker_id,
        data_center_id=settings.snowflake_data_center_id,
    )
    # 调用户服务的 HTTP 客户端：总超时 10 秒，建立连接最多 3 秒
    http = httpx.AsyncClient(timeout=httpx.Timeout(10, connect=3))
    registry: NacosRegistry | None = None  # Nacos 注册中心，等 lifespan 启动时才创建
    instance: ServiceInstance | None = None  # 本服务实例信息，等 lifespan 里再填
    # 雪花节点租约：防止两台机器同时用同一个 worker_id 生成重复 ID
    lease = SnowflakeNodeLease(
        cast(LeaseStore, redis),
        data_center_id=settings.snowflake_data_center_id,
        worker_id=settings.snowflake_worker_id,
        owner_label=f"{settings.service_name}:api",
    )
    lease_stop = asyncio.Event()  # 通知“续租任务停下来”的开关
    lease_task: asyncio.Task[None] | None = None  # 续租后台任务，lifespan 启动时创建

    # 服务发现：给一个路由键（比如用户ID），返回 UserService 的基地址
    async def resolve(routing_key: str) -> str:
        if registry is None:
            # 还没启动完或注册中心没连上，先当成不可用
            raise RedPacketError(ErrorCode.SERVICE_UNAVAILABLE, "用户服务不可用")
        candidates = await registry.discover("UserService")  # 拉取所有可用实例
        target = registry.choose_instance(candidates, routing_key=routing_key)  # 按 key 稳定选一个
        port = target.metadata.get("httpPort", str(target.port))  # 优先用注册时写的 http 端口
        return f"http://{target.ip}:{int(port)}"

    # 默认用真实 HTTP 客户端；测试时可以用 users_override 替换掉
    users = users_override or UserServiceClient(
        http,
        resolve,
        ServiceTokenCodec(JwtCodec(settings.service_jwt_secret)),
    )
    # 业务层：把数据库、Redis、用户校验、ID 生成器都装配进去
    service = RedPacketApplication(
        sessions,
        RedPacketRedis(redis, ttl_seconds=settings.red_packet_cache_ttl_seconds),
        redis,
        users,
        ids,
        expire_seconds=settings.red_packet_expire_seconds,
    )

    # lifespan：应用启动时初始化，关闭时按顺序清理
    @asynccontextmanager  # 把下面的函数变成异步上下文管理器
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        nonlocal registry, instance, lease_task  # 要修改外层变量
        await lease.acquire()  # 先抢雪花节点租约；抢不到就启动失败，避免 ID 重复
        lease_task = asyncio.create_task(lease.maintain(lease_stop))  # 后台定期续租
        _app.state.snowflake_lease_required = True  # readiness 探针会看这个标记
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
            ip=settings.service_advertise_host,  # 对外广告的地址（容器里不能写 127.0.0.1）
            port=settings.service_port,
            # 元数据里带协议和 HTTP 端口，别的服务发现后能直接拼地址
            metadata={"protocol": "http", "httpPort": str(settings.service_port)},
        )
        await registry.register(instance)  # 注册到 Nacos，网关/其他服务才能发现
        try:
            yield  # 应用正常运行，直到收到关闭信号
        finally:
            # 关闭顺序：先停续租，再释放租约、注销实例，最后关各种客户端
            lease_stop.set()
            assert lease_task is not None  # 这里只是让类型检查器放心
            await lease_task  # 等续租任务真正退出
            await lease.release()
            await registry.deregister(instance)  # 先从注册中心摘掉，停止接新流量
            await registry.close()
            await http.aclose()
            await redis.aclose()
            await auth_redis.aclose()
            await engine.dispose()  # 关闭数据库连接池

    app = FastAPI(title="XunZhouIM RedPacketService", lifespan=lifespan)
    # 把依赖挂到 app.state，路由和依赖注入里直接取
    app.state.red_packet_service = service
    app.state.sessions = sessions
    app.state.redis = redis
    app.state.auth_redis = auth_redis
    app.state.engine = engine
    app.state.internal_http = http
    app.state.snowflake_lease = lease
    app.state.snowflake_lease_required = False

    # 绑定请求上下文并回写追踪头
    @app.middleware("http")  # 注册中间件：每个请求都会先经过这里
    async def request_context(
        request: Request,
        call_next: RequestResponseEndpoint,
    ) -> Response:
        with bind_request_context(  # 把请求头里的追踪ID绑到当前协程，用完自动清理
            request_id=request.headers.get("X-Request-Id"),
            correlation_id=request.headers.get("X-Correlation-Id"),
        ) as context:
            response = await call_next(request)  # 继续走后面的路由
            # 把最终使用的 ID 写回响应头，方便前端/网关串链路
            response.headers["X-Request-Id"] = context.request_id
            response.headers["X-Correlation-Id"] = context.correlation_id
            return response

    # 统一执行入口：包一层指标统计 + 未预期异常兜底
    async def invoke(operation: str, action: Awaitable[T]) -> T:
        started = time.monotonic()  # 单调时钟，不受系统时间调整影响
        try:
            result = await action
        except RedPacketError:
            REQUESTS.labels(operation, "error").inc()  # 业务异常：计数后原样抛
            raise
        except Exception as exc:
            REQUESTS.labels(operation, "error").inc()
            # 未预期异常：对外只说“系统错误”，细节留在异常链/日志里
            raise RedPacketError(ErrorCode.SYSTEM_ERROR, "系统错误") from exc
        finally:
            # 不管成功还是失败，都把耗时记进直方图
            DURATION.labels(operation).observe(time.monotonic() - started)
        REQUESTS.labels(operation, "success").inc()
        return result
    # 发红包接口
    @app.post("/api/chat/redPacket/send")  # 注册 POST 接口 /api/chat/redPacket/send
    async def send(
        payload: RedPacketSendRequest,  # 请求体：发红包参数
        access: Annotated[str | None, Header(alias="Access-Token")] = None,  # 请求头里的登录令牌
    ) -> dict[str, object]:
        user_id = await auth.user(access)  # 验 token，拿到真实用户ID
        if user_id != payload.sender_id:
            # 不能替别人发红包：token 里的用户必须和 body 里的 senderId 一致
            raise RedPacketError(ErrorCode.TOKEN_MISMATCH, "令牌与用户不匹配")
        result = await invoke("send", service.send(payload))  # 统一记指标 + 异常兜底
        return BaseResponse.success(result).to_wire()  # 统一响应壳，字段转驼峰

    # 领红包接口
    @app.post("/api/chat/redPacket/receive")  # 注册 POST 接口 /api/chat/redPacket/receive
    async def receive(
        payload: RedPacketReceiveRequest,  # 请求体：领红包参数
        access: Annotated[str | None, Header(alias="Access-Token")] = None,
    ) -> dict[str, object]:
        user_id = await auth.user(access)
        if user_id != payload.user_id:
            # 同理：只能给自己领，不能拿别人的身份领红包
            raise RedPacketError(ErrorCode.TOKEN_MISMATCH, "令牌与用户不匹配")
        result = await invoke("receive", service.receive(payload))
        return BaseResponse.success(result).to_wire()

    # 红包详情接口：带一页领取记录
    @app.get("/api/chat/redPacket/")  # 注册 GET 接口 /api/chat/redPacket/
    async def detail(
            redPacketId: int,  # 要查哪个红包
            access: Annotated[str | None, Header(alias="Access-Token")] = None,
            pageNum: Annotated[int, Query(ge=1)] = 1,  # 页码从 1 开始
            pageSize: Annotated[int, Query(ge=1, le=100)] = 10,  # 每页 1~100 条
    ) -> dict[str, object]:
        viewer = await auth.user(access)  # 用 token 识别“谁在看”
        result = await invoke(
            "detail",
            service.detail(
                redPacketId,
                viewer_id=viewer,  # 服务层用它校验有没有权限看
                page_num=pageNum,
                page_size=pageSize,
            ),
        )
        return BaseResponse.success(result).to_wire()

    # 用户余额查询接口：data 直接返回余额整数，单位分
    @app.get("/api/chat/redPacket/balance")  # 注册 GET 接口 /api/chat/redPacket/balance
    async def balance(
            access: Annotated[str | None, Header(alias="Access-Token")] = None,  # 请求头里的登录令牌
    ) -> dict[str, object]:
        user_id = await auth.user(access)  # 验 token，拿到真实用户ID
        result = await invoke("balance", service.balance(user_id))
        return BaseResponse[int].success(result).to_wire()  # 统一响应壳，字段转驼峰

    # 红包基础信息接口：不带领取人列表，轻量一些
    @app.get("/api/chat/redPacket/basic")  # 注册 GET 接口 /api/chat/redPacket/basic
    async def basic(
            redPacketId: int,
            access: Annotated[str | None, Header(alias="Access-Token")] = None,
    ) -> dict[str, object]:
        viewer = await auth.user(access)
        result = await invoke("basic", service.basic(redPacketId, viewer_id=viewer))
        return BaseResponse.success(result).to_wire()


    # 业务异常统一处理：HTTP 状态码仍是 200，业务错误放在响应体 code 字段里
    @app.exception_handler(RedPacketError)  # 红包错误统一交给下面的函数处理
    async def business_error(_request: Request, exc: RedPacketError) -> JSONResponse:
        body = BaseResponse[None](code=exc.code, data=None, message=exc.message)
        return JSONResponse(status_code=200, content=body.to_wire())

    # 参数校验失败（FastAPI/Pydantic 抛的）：不把详细校验信息暴露给前端
    @app.exception_handler(RequestValidationError)  # 请求校验错误统一交给下面的函数处理
    async def validation_error(_request: Request, _exc: RequestValidationError) -> JSONResponse:
        body = BaseResponse[None].error(
            ErrorCode.INVALID_PARAMETER_ERROR,
            message="请求参数格式错误",
        )
        return JSONResponse(status_code=200, content=body.to_wire())

    # 存活探针：进程还在就返回 UP，不检查依赖
    @app.get("/health/live")  # 注册 GET 接口 /health/live
    async def live() -> dict[str, str]:
        return {"status": "UP"}

    # 就绪探针：租约、Redis、MySQL 都正常才算“可以接流量”
    @app.get("/health/ready")  # 注册 GET 接口 /health/ready
    async def ready() -> dict[str, str]:
        if app.state.snowflake_lease_required and not lease.held:
            # 租约丢了：可能已经有别的实例接管了这个 worker_id，继续生成 ID 会冲突
            raise RuntimeError("Snowflake node lease lost")
        if not await redis.ping() or not await auth_redis.ping():
            raise RuntimeError("Redis unavailable")  # 两个 Redis 都要能 ping 通
        async with sessions() as session:  # 开一个数据库会话，用完自动关闭
            await session.scalar(text("SELECT 1"))  # 最简单的 MySQL 探活
        return {"status": "UP"}

    # Prometheus 抓取入口：把当前进程的指标按文本格式吐出去
    @app.get("/metrics")  # 注册 GET 接口 /metrics
    async def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app  # 交给 uvicorn 或测试使用
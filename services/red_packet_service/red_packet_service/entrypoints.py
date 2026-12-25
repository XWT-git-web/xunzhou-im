"""Independent RedPacketService API, consumer and scheduler entrypoints."""
# 红包服务的三个进程入口：
#   api_main        → 起 HTTP 服务（uvicorn）
#   worker_main     → 跑 Outbox 发布器 + 4 个 Kafka 消费者
#   scheduler_main  → 跑到期调度、对账补偿、数据库兜底过期
# 拆成独立进程，谁挂了不影响另外两个

import asyncio  # 异步编程
import logging  # 日志：outbox 遇到可重试的数据库冲突时记录下来
from typing import Any, NoReturn, cast  # Any 通用类型；NoReturn 表示“永远不会正常返回”；cast 强转类型

import uvicorn  # ASGI 服务器
from sqlalchemy.exc import OperationalError  # 数据库瞬时错误：死锁/锁等待超时

logger = logging.getLogger(__name__)  # 当前模块日志器


# 判断是不是可以重试的锁冲突：MySQL 1205 锁等待超时 / 1213 死锁
def _is_retryable_lock_error(error: OperationalError) -> bool:
    code = getattr(error.orig, "args", (None,))[0]
    return code in (1205, 1213)

from aiokafka import AIOKafkaProducer  # type: ignore[import-untyped]  # Kafka 生产者
from xunzhou.contracts import ErrorCode
from xunzhou.contracts.enums import UserState

from xunzhou.contracts.http.internal import UserInfo

from xunzhou.foundation.ids import LeaseStore, SnowflakeGenerator, SnowflakeNodeLease
from redis.asyncio import Redis

from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine

from red_packet_service.app import create_app

from red_packet_service.config import RedPacketSettings, redis_url_for_database
from red_packet_service.redis_store import RedPacketRedis
from red_packet_service.scheduler import ExpirationScheduler
from red_packet_service.service import RedPacketApplication
from red_packet_service.workers import (
    EventHandlers,
    KafkaProducer,
    OutboxPublisher,
    consumers,
)

# Worker 占位用户端口：worker 只做结算/过期，不应该去调用户服务
# 万一哪条代码路径真的调了，这里直接 AssertionError，把 bug 暴露出来
class WorkerUsers:
    """Worker settlement paths never perform user-service calls."""

    # 查询用户状态：worker 不该用到
    async def user_state(self, user_id: int) -> UserState | None:
        raise AssertionError(f"unexpected worker user lookup: {user_id}")

    # 校验单聊发红包权限：worker 不该用到
    async def validate_direct(
        self,
        *,  # 星号后面的参数只能按名字传
        sender_id: int,
        receiver_id: int,
        session_id: int,
    ) -> tuple[bool, ErrorCode | None, str | None]:
        del sender_id, receiver_id, session_id  # 只是消掉“未使用变量”的告警
        raise AssertionError("unexpected worker validation")

    # 判断是否为群成员：worker 不该用到
    async def group_membership(self, user_id: int, session_id: int) -> bool:
        del user_id, session_id
        raise AssertionError("unexpected worker membership lookup")

    # 查询群成员数：worker 不该用到
    async def group_member_count(self, session_id: int) -> int:
        raise AssertionError(f"unexpected worker member count: {session_id}")

    # 批量查询用户信息：worker 不该用到
    async def users(self, user_ids: set[int]) -> dict[int, UserInfo]:
        raise AssertionError(f"unexpected worker batch lookup: {len(user_ids)}")

# 加载配置：从环境变量/默认值生成 RedPacketSettings
def settings() -> RedPacketSettings:
    return RedPacketSettings()  # type: ignore[call-arg]

# API 进程入口
def api_main() -> None:
    configured = settings()
    uvicorn.run(  # 启动 uvicorn，把 create_app 生成的 FastAPI 应用跑起来
        create_app(configured),
        host=configured.service_host,
        port=configured.service_port,
        workers=1,  # 只用一个进程：lifespan 里的租约/注册逻辑不希望被多进程重复执行
    )

# 构建 Worker/Scheduler 共用的应用依赖
# worker_offset：在配置的雪花机器号上再加一个偏移，避免和 API、以及彼此之间撞号
def build_worker_service(
    configured: RedPacketSettings,
    *,  # 星号后面的参数只能按名字传
    worker_offset: int = 0,
) -> tuple[RedPacketApplication, RedPacketRedis, Redis, AsyncEngine]:
    engine = create_async_engine(configured.mysql_dsn, pool_pre_ping=True)  # MySQL 引擎
    sessions = async_sessionmaker(engine, expire_on_commit=False)  # 会话工厂
    redis = Redis.from_url(  # 业务 Redis
        redis_url_for_database(configured.redis_url, configured.redis_db),
        decode_responses=True,
        protocol=2,
    )
    store = RedPacketRedis(redis, ttl_seconds=configured.red_packet_cache_ttl_seconds)  # 金额池/到期队列封装
    # 机器号 = 配置里的雪花机器号 + 偏移；API 用基础值，worker 用 +1，scheduler 用 +2
    worker_id = configured.snowflake_worker_id + worker_offset
    if worker_id > 31:
        # 雪花机器号只有 5 位，最大 31，超了会生成非法 ID
        raise ValueError("RedPacket worker/scheduler Snowflake offset exceeds 31")
    service = RedPacketApplication(
        sessions,
        store,
        redis,
        WorkerUsers(),  # 占位用户端口：worker 不该发用户服务调用
        SnowflakeGenerator(
            worker_id=worker_id,
            data_center_id=configured.snowflake_data_center_id,
        ),
        expire_seconds=configured.red_packet_expire_seconds,
    )
    return service, store, redis, engine

# 运行 Outbox 发布与 Kafka 消费
async def run_worker(configured: RedPacketSettings) -> NoReturn:
    service, store, redis, engine = build_worker_service(configured, worker_offset=1)
    # 用和生成器相同的 worker_id 抢租约，保证“编号唯一”这个前提成立
    lease = SnowflakeNodeLease(
        cast(LeaseStore, redis),
        data_center_id=service.ids.data_center_id,
        worker_id=service.ids.worker_id,
        owner_label=f"{configured.service_name}:worker",
    )
    await lease.acquire()
    lease_stop = asyncio.Event()
    lease_task = asyncio.create_task(lease.maintain(lease_stop))  # 后台续租
    raw_producer = AIOKafkaProducer(
        bootstrap_servers=configured.kafka_bootstrap_servers,
        client_id=f"{configured.kafka_client_id}-worker",
        acks="all",  # 等所有副本确认，避免“以为发出去了其实丢了”
        enable_idempotence=True,  # 开启幂等生产，重试不会写出重复消息
    )
    await raw_producer.start()
    producer = KafkaProducer(raw_producer)  # 包一层，支持 send_json/send_raw
    publisher = OutboxPublisher(
        service.sessions,
        producer,
        batch_size=configured.outbox_batch_size,
        max_attempts=configured.outbox_max_attempts,
    )
    handlers = EventHandlers(
        service,
        store,
        expire_seconds=configured.red_packet_expire_seconds,
    )
    # 组装 4 个消费者：创建、领取、领完、过期
    runners = consumers(
        configured.kafka_bootstrap_servers,
        configured.kafka_client_id,
        producer,
        handlers,
    )

    # Outbox 发布循环：有活就连续发，没活才睡一会儿
    async def publish_loop() -> NoReturn:
        while True:
            try:
                count = await publisher.run_once()
            except OperationalError as error:
                # 认领事件时并发更新同一批 outbox 行可能死锁；这是瞬时错误，
                # 记日志后等下一轮重试即可，不能让整个 worker 退出
                if not _is_retryable_lock_error(error):
                    raise
                logger.warning("outbox claim hit lock conflict, retry next round: %s", error)
                await asyncio.sleep(configured.outbox_poll_seconds)
                continue
            if count == 0:
                await asyncio.sleep(configured.outbox_poll_seconds)

    # 一个发布任务 + 每个消费者一个任务，全部并发跑
    tasks: list[asyncio.Task[Any]] = [asyncio.create_task(publish_loop())]
    tasks.extend(asyncio.create_task(runner.run()) for runner in runners)
    try:
        await asyncio.gather(*tasks)  # 任意一个任务异常退出，gather 就会抛出来
    finally:
        # 收尾：先取消所有任务并等它们结束，再释放租约和各种连接
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        lease_stop.set()
        await lease_task
        await lease.release()
        await raw_producer.stop()
        await redis.aclose()
        await engine.dispose()
    # 上面的循环理论上永不返回；真返回了说明逻辑有问题，主动报错
    raise AssertionError("worker loop returned unexpectedly")

# Worker 进程入口
def worker_main() -> None:
    asyncio.run(run_worker(settings()))  # 起事件循环，跑 Outbox 发布与 Kafka 消费

# 运行到期调度与对账补偿
async def run_scheduler(configured: RedPacketSettings) -> NoReturn:
    service, store, redis, engine = build_worker_service(configured, worker_offset=2)
    # scheduler 也要租约：它用雪花 ID 给补偿结算兜底，编号同样不能和别人撞
    lease = SnowflakeNodeLease(
        cast(LeaseStore, redis),
        data_center_id=service.ids.data_center_id,
        worker_id=service.ids.worker_id,
        owner_label=f"{configured.service_name}:scheduler",
    )
    await lease.acquire()
    lease_stop = asyncio.Event()
    lease_task = asyncio.create_task(lease.maintain(lease_stop))
    raw_producer = AIOKafkaProducer(
        bootstrap_servers=configured.kafka_bootstrap_servers,
        client_id=f"{configured.kafka_client_id}-scheduler",
        acks="all",
        enable_idempotence=True,
    )
    await raw_producer.start()
    scheduler = ExpirationScheduler(
        store,
        KafkaProducer(raw_producer),
        lease_ms=configured.scheduler_lease_ms,
        batch_size=configured.scheduler_batch_size,
    )
    try:
        while True:
            # 1. 从 Redis 到期队列领到点红包，发过期事件
            await scheduler.run_once()
            # 2. 对账补偿：Redis 里已领、数据库还没落账的补结算
            await service.reconcile_claims(limit=configured.red_packet_reconcile_batch_size)
            # 3. 数据库兜底过期：防止 Redis 队列丢数据
            await service.expire_due_from_database(limit=configured.scheduler_batch_size)
            await asyncio.sleep(configured.scheduler_poll_seconds)
    finally:
        lease_stop.set()
        await lease_task
        await lease.release()
        await raw_producer.stop()
        await redis.aclose()
        await engine.dispose()
        # 同上，正常情况不会走到这里
    raise AssertionError("scheduler loop returned unexpectedly")

# Scheduler 进程入口
def scheduler_main() -> None:
    asyncio.run(run_scheduler(settings()))  # 起事件循环，跑到期调度与对账补偿
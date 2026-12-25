"""Outbox publisher and Kafka consumers of the red packet service."""

import asyncio  # 异步编程
import json  # JSON 处理
from collections.abc import Awaitable, Callable
from typing import Any, Protocol

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer  # type: ignore[import-untyped]
from xunzhou.contracts.events import (
    RedPacketCompleted,
    RedPacketCreated,
    RedPacketReceived,
    parse_red_packet_expiration,
)

from xunzhou.contracts.events.topics import ConsumerGroup, KafkaTopic

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from red_packet_service.outbox import (
    ClaimedEvent,
    claim_events,
    mark_failed,
    mark_published,
)
from red_packet_service.redis_store import RedPacketRedis
from red_packet_service.service import RedPacketApplication

# Kafka 生产者端口
class ProducerPort(Protocol):
    # 发送 JSON 消息
    async def send_json(
        self,
        *,  # 星号后面的参数只能按名字传
        topic: str,
        key: str | None,
        payload: dict[str, Any],
        headers: dict[str, Any] | None = None,
    ) -> None: ...

    # 发送原始字节消息
    async def send_raw(self, *, topic: str, key: str | None, payload: bytes) -> None: ...


# Kafka JSON/原始消息生产者
class KafkaProducer:
    def __init__(self, producer: AIOKafkaProducer) -> None:  # 构造方法: 创建对象时把依赖存起来
        self.producer = producer

    # 发送 JSON 消息
    async def send_json(
        self,
        *,  # 星号后面的参数只能按名字传
        topic: str,
        key: str | None,
        payload: dict[str, Any],
        headers: dict[str, Any] | None = None,
    ) -> None:
        # 编码后请求头
        encoded_headers = [(name, str(value).encode()) for name, value in (headers or {}).items()]
        await self.producer.send_and_wait(
            topic,
            key=key.encode() if key else None,
            # value(值): 转成 JSON 字符串编码成字节
            value=json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode(),
            headers=encoded_headers,
        )

    # 发送原始字节消息
    async def send_raw(self, *, topic: str, key: str | None, payload: bytes) -> None:
        await self.producer.send_and_wait(
            topic,
            key=key.encode() if key else None,
            value=payload,
        )


# Outbox 事件发布器
class OutboxPublisher:
    def __init__(  # 构造方法: 创建对象时把依赖存起来
        self,
        sessions: async_sessionmaker[AsyncSession],
        producer: ProducerPort,
        *,  # 星号后面的参数只能按名字传
        batch_size: int,
        max_attempts: int,
    ) -> None:
        self.sessions = sessions
        self.producer = producer
        self.batch_size = batch_size
        self.max_attempts = max_attempts

    # 认领一批并尝试发布
    async def run_once(self) -> int:
        # 开数据库会话 session, 再开启事务(出错自动回滚)
        async with self.sessions() as session, session.begin():
            events = await claim_events(session, limit=self.batch_size)
        for event in events:
            await self._publish(event)
        return len(events)

    # 发布单条;失败记重试/死信
    async def _publish(self, event: ClaimedEvent) -> None:
        try:  # 下面这段可能出错, 出错交给 except 处理
            await self.producer.send_json(
                topic=event.topic,
                key=event.key,
                payload=event.payload,
                headers=event.headers,
            )
        except Exception as exc:  # 任何异常都在这里接住, 记作 exc
            # 开数据库会话 session, 再开启事务(出错自动回滚)
            async with self.sessions() as session, session.begin():
                await mark_failed(
                    session,
                    event.event_id,
                    attempts=event.attempts,
                    max_attempts=self.max_attempts,
                    reason=type(exc).__name__,
                )
            return
        # 开数据库会话 session, 再开启事务(出错自动回滚)
        async with self.sessions() as session, session.begin():
            await mark_published(session, event.event_id)


# 红包领域事件处理
class EventHandlers:
    def __init__(  # 构造方法: 创建对象时把依赖存起来
        self,
        service: RedPacketApplication,
        redis_store: RedPacketRedis,
        *,  # 星号后面的参数只能按名字传
        expire_seconds: int,
    ) -> None:
        self.service = service
        self.redis_store = redis_store
        self.expire_seconds = expire_seconds

    # 创建后登记到期时间
    async def created(self, payload: bytes) -> None:
        event = RedPacketCreated.model_validate_json(payload)
        await self.redis_store.register_expiry(
            event.red_packet_id,
            event.create_time + self.expire_seconds * 1000,
        )

    # 领取事件落库入账
    async def received(self, payload: bytes) -> None:
        await self.service.settle_event(RedPacketReceived.model_validate_json(payload))

    # 完成后清理缓存
    async def completed(self, payload: bytes) -> None:
        event = RedPacketCompleted.model_validate_json(payload)
        await self.service.cleanup_completed(event.red_packet_id)

    # 处理过期退款
    async def expired(self, payload: bytes) -> None:
        await self.service.expire(parse_red_packet_expiration(payload))


# Kafka 消费者:重试后进 DLQ
class ConsumerRunner:
    def __init__(  # 构造方法: 创建对象时把依赖存起来
        self,
        consumer: AIOKafkaConsumer,
        producer: ProducerPort,
        handler: Callable[[bytes], Awaitable[None]],
        *,  # 星号后面的参数只能按名字传
        topic: str,
        max_attempts: int = 3,
    ) -> None:
        self.consumer = consumer
        self.producer = producer
        self.handler = handler
        self.topic = topic
        self.max_attempts = max_attempts

    # 消费循环
    async def run(self) -> None:
        await self.consumer.start()
        try:  # 下面这段可能出错, 出错交给 except 处理
            async for record in self.consumer:  # 异步逐个取出 消费者 里的元素, 记作 记录
                error: Exception | None = None  # 错误先设为空, 类型是异常(可为空)
                for attempt in range(1, self.max_attempts + 1):
                    try:  # 下面这段可能出错, 出错交给 except 处理
                        await self.handler(record.value)
                        error = None
                        break  # 跳出循环
                    except Exception as exc:  # 任何异常都在这里接住, 记作 exc
                        error = exc
                        if attempt < self.max_attempts:
                            await asyncio.sleep(0.05 * 2 ** (attempt - 1))
                if error is not None:
                    await self.producer.send_json(
                        topic=f"{self.topic}.dlq",
                        key=record.key.decode() if record.key else None,
                        payload={
                            "sourceTopic": self.topic,  # "sourceTopic": Topic
                            "partition": record.partition,  # "partition": 记录的分区
                            "offset": record.offset,  # "offset": 记录的偏移
                            "error": type(error).__name__,  # "error": 调用 type(类型)的名字
                        },
                    )
                await self.consumer.commit()
        finally:  # 不管成功还是出错, 最后都执行这里
            await self.consumer.stop()

# 组装红包相关消费者
def consumers(
    bootstrap_servers: str,
    client_id: str,
    producer: ProducerPort,
    handlers: EventHandlers,
) -> list[ConsumerRunner]:
    definitions = (
        (KafkaTopic.RED_PACKET_CREATION, ConsumerGroup.RED_PACKET_DELAY_ENQUEUER, handlers.created),
        (KafkaTopic.RED_PACKET_RECEIVE, ConsumerGroup.RED_PACKET_RECEIVE, handlers.received),
        (KafkaTopic.RED_PACKET_COMPLETED, ConsumerGroup.RED_PACKET_COMPLETED, handlers.completed),
        (KafkaTopic.RED_PACKET_EXPIRATION, ConsumerGroup.RED_PACKET_EXPIRATION, handlers.expired),
    )
    return [
        ConsumerRunner(  # 创建Kafka 消费者:重试后进 DLQ
            AIOKafkaConsumer(
                str(topic),
                bootstrap_servers=bootstrap_servers,
                client_id=f"{client_id}-{group}",
                group_id=str(group),
                enable_auto_commit=False,
                auto_offset_reset="earliest",
            ),
            producer,
            handler,
            topic=str(topic),
        )
        for topic, group, handler in definitions
    ]

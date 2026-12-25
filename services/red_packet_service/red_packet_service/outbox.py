"""Red packet outbox: write events in the business transaction."""
# 红包服务的 Outbox（发件箱）：业务写库时，顺手把“要发的消息”也写进同一张表
# 这样业务数据落库成功，消息就不会丢；之后再由后台发布器把 pending 的事件发去 Kafka

"""Red packet outbox: write, claim and publish bookkeeping."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from xunzhou.foundation.context import current_request_context
from sqlalchemy import and_, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from red_packet_service.storage.models import OutboxEvent

# 已认领、等待发布的事件：发布器从数据库捞出来之后，用这个对象在内存里传递
@dataclass(frozen=True, slots=True)  # 数据类：自动生成构造方法；frozen 不可改，slots 省内存
class ClaimedEvent:
    event_id: str  # 事件唯一ID，日志追踪和消费端去重都能用
    topic: str  # 要发去哪个 Kafka topic
    key: str | None  # 分区键，可为空；同一个业务的消息尽量落同一分区
    payload: dict[str, Any]  # 消息体（JSON）
    headers: dict[str, Any]  # 消息头（JSON）
    attempts: int  # 已经尝试发过几次，用来限制重试次数

# 写入 Outbox 事件：注意这里是 session.add，不是直接 commit
# 它必须和业务写库共用同一个事务：业务提交它就一起提交，业务回滚它也跟着回滚
def add_event(
    session: AsyncSession,
    *,  # 星号后面的参数只能按名字传
    event_id: str,
    aggregate_id: int,
    event_type: str,
    topic: str,
    key: str | None,
    payload: dict[str, Any],
) -> None:
    # 取当前请求上下文；如果没有（比如后台任务里调用），就是 None
    context = current_request_context()
    session.add(  # 放进会话，等业务 flush/commit 时一起写库
        OutboxEvent(
            event_id=event_id,
            aggregate_type="red_packet",  # 来源类型固定为红包服务
            aggregate_id=str(aggregate_id),  # 来源ID转成字符串，表里对应的是字符串列
            event_type=event_type,  # 事件类型，比如 red_packet.created
            topic=topic,
            event_key=key,  # 对应表里的 event_key（分区键）
            payload=payload,
            headers={
                "event-id": event_id,  # 事件ID：方便日志追踪，也可供消费端去重
                "schema-version": "1",  # 消息格式版本，将来改结构时用来兼容老消费者
                # 有上下文就带上 correlation-id，方便跨服务串起同一条链路；没有就不加这个键
                **({"correlation-id": context.correlation_id} if context is not None else {}),
            },
            status="pending",  # 初始状态：待发布
            attempts=0,  # 还没发过
            available_at=datetime.now(),  # 现在就可以发（失败重试时会把时间往后推）
        )
    )

# 认领一批待发布事件：把状态改成 publishing 并给一个租约，防止多个发布器抢同一条
# 谁先锁到行谁就负责发；发完要 ack（标成 published），失败要释放或延后重试
async def claim_events(
    session: AsyncSession,
    *,  # 星号后面的参数只能按名字传
    limit: int,
    lease_seconds: int = 30,
) -> tuple[ClaimedEvent, ...]:
    # 用本地时间跟库里的 DATETIME 对齐（两边都是不带时区的 naive 时间）
    now = datetime.now()
    # 可认领的两种情况：
    #   1. 从没发过（pending）或失败待重试（retry_wait），并且到了可发时间；
    #   2. 之前有人领了但租约过期（publishing 且 available_at 已过），说明它可能挂了，捡回来重发
    claimable = or_(
        and_(OutboxEvent.status.in_(("pending", "retry_wait")), OutboxEvent.available_at <= now),
        and_(OutboxEvent.status == "publishing", OutboxEvent.available_at <= now),
    )
    rows: Sequence[OutboxEvent] = (
        await session.scalars(
            select(OutboxEvent)
            .where(OutboxEvent.aggregate_type == "red_packet", claimable)  # 只认领红包服务自己的事件
            .order_by(OutboxEvent.created_time)  # 先产生先发，别插队
            .with_for_update(skip_locked=True)  # 行锁 + 跳过别人已锁住的行，多个发布器能并行
            .limit(limit)  # 一次最多领 batch_size 条
        )
    ).all()
    claimed = []  # 这次认领到的事件，转成内存对象返回
    for row in rows:
        row.status = "publishing"  # 标记：已被认领、正在发
        row.attempts += 1  # 领的时候就记一次尝试，失败重试也不会漏计
        row.available_at = now + timedelta(seconds=lease_seconds)  # 租约：30 秒内别人不会再来抢这条
        claimed.append(
            ClaimedEvent(
                row.event_id,
                row.topic,
                row.event_key,
                dict(row.payload),  # 复制一份，避免 ORM 对象后续变化影响已认领的数据
                dict(row.headers or {}),  # headers 可能为空，兜底成空字典
                row.attempts,
            )
        )
    return tuple(claimed)


# 发布成功后的 ack：把事件从 publishing 改成 published
# 只改还处于 publishing 的行，避免把已经被别人处理成别的状态又覆盖回去
async def mark_published(session: AsyncSession, event_id: str) -> None:
    await session.execute(
        update(OutboxEvent)
        .where(
            OutboxEvent.event_id == event_id,  # 找这条事件
            OutboxEvent.status == "publishing",  # 且它仍在“发送中”，这次 ack 才有效
        )
        .values(
            status="published",  # 已发布
            published_time=datetime.now(),  # 记下发送成功的时间
            last_error=None,  # 之前如果有错误信息，顺手清掉
        )
    )

# 发布失败后的记账：要么等一会儿重试，要么次数用完进死信
async def mark_failed(
    session: AsyncSession,
    event_id: str,
    *,  # 星号后面的参数只能按名字传
    attempts: int,
    max_attempts: int,
    reason: str,
) -> None:
    # 尝试次数达到上限，就不再自动重试，进 dead_letter（死信）等人工处理
    terminal = attempts >= max_attempts
    await session.execute(
        update(OutboxEvent)
        .where(
            OutboxEvent.event_id == event_id,  # 找这条事件
            OutboxEvent.status == "publishing",  # 只处理仍在“发送中”的，避免误改
        )
        .values(
            status="dead_letter" if terminal else "retry_wait",  # 到上限进死信，否则等下一轮重试
            # 指数退避：2、4、8、16…秒，指数封顶 8（最大 256 秒），别太频繁地重试
            available_at=datetime.now() + timedelta(seconds=min(300, 2 ** min(attempts, 8))),
            last_error=reason[:1000],  # 只留前 1000 个字符，避免把超长堆栈塞进库
        )
    )
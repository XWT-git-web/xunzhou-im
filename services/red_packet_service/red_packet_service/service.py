"""Red packet application service: send, receive, settle and expire."""

# Client-visible Chinese messages are part of the client contract and are intentional.
# ruff: noqa: RUF001

import hashlib  # 哈希算法
import json  # JSON 处理
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, cast
from zoneinfo import ZoneInfo

from xunzhou.contracts import ErrorCode, error_message
from xunzhou.contracts.enums import (
    BalanceLogType,
    MessageType,
    RedPacketStatus,
    RedPacketType,
    SessionType,
    UserState,
)

from xunzhou.contracts.events import RedPacketCompleted, RedPacketCreated, RedPacketReceived

from xunzhou.contracts.events.topics import KafkaTopic
from xunzhou.contracts.http import (
    ReceiveResult,
    RedPacketBasic,
    RedPacketDetail,
    RedPacketReceiveRecord,
    RedPacketReceiveRequest,
    RedPacketSendRequest,
    RedPacketSendResponse,
)

from xunzhou.contracts.websocket import MessageBody, MessageRequest
from xunzhou.foundation.ids import SnowflakeGenerator
from redis.asyncio import Redis
from sqlalchemy import func, select, update
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.engine import CursorResult

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from red_packet_service.allocation import allocate_normal, allocate_random
from red_packet_service.errors import RedPacketError
from red_packet_service.outbox import add_event

from red_packet_service.ports import UserValidationPort, can_access_packet
from red_packet_service.redis_store import RedPacketRedis
from red_packet_service.storage.models import (
    BalanceLog,
    RedPacket,
    RedPacketReceive,
    UserBalance,
)

# 转成接口约定的时间文本: UTC, 精确到毫秒
def to_wire_time(value: datetime) -> str:
    # aware: 值的tzinfo 时取 值, 否则取 把值里的 换成
    aware = value if value.tzinfo else value.replace(tzinfo=ZoneInfo("Asia/Shanghai"))
    return aware.astimezone(UTC).isoformat(timespec="milliseconds")

# 获取当前时间,不带时区信息
def now() -> datetime:
    return datetime.now(ZoneInfo("Asia/Shanghai")).replace(tzinfo=None)

# 将金额转换为分,最多保留两位小数
def to_fen(amount: Decimal) -> int:
    fen = amount * 100  # 分: 金额 * 100
    if fen != fen.to_integral_value():
        # 红包金额最多保留两位小数
        raise RedPacketError(ErrorCode.PARAMS_ERROR, "红包金额最多保留两位小数")
    return int(fen)

# 将金额转换为元,最多保留两位小数
def to_yuan(amount: int) -> Decimal:
    return (Decimal(amount) / Decimal(100)).quantize(Decimal("0.00"))


# 红包服务
class RedPacketApplication:
    # 初始化
    def __init__(  # 构造方法: 创建对象时把依赖存起来
        self,
        sessions: async_sessionmaker[AsyncSession],
        redis_store: RedPacketRedis,
        dedupe_redis: Redis,
        users: UserValidationPort,
        ids: SnowflakeGenerator,
        *,  # 星号后面的参数只能按名字传
        expire_seconds: int = 24 * 3600,
    ) -> None:
        self.sessions = sessions
        self.redis_store = redis_store
        self.dedupe_redis = dedupe_redis
        self.users = users
        self.ids = ids
        self.expire_seconds = expire_seconds

    # 发送红包：校验 -> 防重 -> 拆金额 -> 扣钱 + 落库 + 写 Redis -> 记事件
    async def send(self, request: RedPacketSendRequest) -> RedPacketSendResponse:
        await self._validate_send(request)  # 先做业务校验（用户状态、权限、份数等）
        duplicate_key: str | None = None  # Redis 防重复键，默认没有
        if request.client_message_id is None:
            # 客户端没给消息ID，就用整个请求算一个指纹，防止连点/重复提交
            # sort_keys=True 让字段顺序固定，ensure_ascii=False 保留中文原样，哈希才稳定
            fingerprint = hashlib.sha256(
                json.dumps(request.to_wire(), sort_keys=True, ensure_ascii=False).encode()
            ).hexdigest()
            # 交给 Redis 做 3 秒互斥：SET NX 成功才算“第一次”，失败说明刚有人发过一样的
            duplicate_key = f"prevent:duplicate:send:{fingerprint}"
            if not await self.dedupe_redis.set(duplicate_key, "1", ex=3, nx=True):
                raise RedPacketError(ErrorCode.OPERATION_ERROR, "操作过于频繁，请稍后再试")

        # 红包ID和消息ID各生成一个雪花ID
        red_packet_id = self.ids.next_id()
        message_id = self.ids.next_id()
        # 前端传的是“元”，内部统一换成“分”来算，避免小数误差
        total_amount = to_fen(request.body.total_amount)
        # 普通红包均分，拼手气红包随机切
        amounts = (
            allocate_normal(total_amount, request.body.total_count)
            if request.body.red_packet_type is RedPacketType.NORMAL
            else allocate_random(total_amount, request.body.total_count)
        )
        created = now()  # 统一用同一个时间戳，创建/更新/过期都基于它
        initialized = False
        try:
            # 打开会话并开启事务：正常退出自动提交，抛异常自动回滚
            async with self.sessions() as session, session.begin():
                # 客户端带了消息ID：先按 (发送人, 消息ID) 查一下，重复请求直接返回原来的红包
                if request.client_message_id:
                    existing = await session.scalar(
                        select(RedPacket).where(
                            RedPacket.sender_id == request.sender_id,
                            RedPacket.client_message_id == request.client_message_id,
                        )
                    )
                    if existing is not None:
                        if existing.message_id is None:
                            # 记录在但消息ID没写进去，属于数据异常
                            raise RedPacketError(ErrorCode.SYSTEM_ERROR, "红包消息ID缺失")
                        # 幂等返回：不重新扣钱，把上次的结果还给客户端
                        return RedPacketSendResponse(
                            red_packet_id=existing.red_packet_id,
                            message_id=existing.message_id,
                        )
                # 扣余额：把“余额够不够”写进 WHERE，让数据库原子完成判断+扣减，防止并发多扣
                debited = cast(
                    CursorResult[Any],
                    await session.execute(
                        update(UserBalance)
                        .where(
                            UserBalance.user_id == request.sender_id,
                            UserBalance.balance >= total_amount,  # 余额不够就更新不到任何行
                        )
                        .values(balance=UserBalance.balance - total_amount, updated_time=created)
                    ),
                )
                if debited.rowcount != 1:
                    # 影响行数不是 1：要么余额不足，要么这个用户的余额记录不存在
                    raise RedPacketError(ErrorCode.OPERATION_ERROR, "余额不足或扣款失败")
                # 红包过期时间 = 创建时间 + 配置的有效期（默认 24 小时）
                expires_at = created + timedelta(seconds=self.expire_seconds)
                # 红包主记录：先记成“待领取”
                session.add(
                    RedPacket(
                        red_packet_id=red_packet_id,
                        sender_id=request.sender_id,
                        receiver_id=request.receiver_id,
                        session_id=request.session_id,
                        session_type=int(request.session_type),
                        red_packet_wrapper_text=request.body.red_packet_wrapper_text,  # 红包上的祝福文案
                        red_packet_type=int(request.body.red_packet_type),
                        total_amount=total_amount,  # 库里存的是分
                        total_count=request.body.total_count,
                        status=int(RedPacketStatus.NOT_COMPLETED),  # 待领取
                        client_message_id=request.client_message_id,
                        message_id=message_id,
                        expires_at=expires_at,
                        created_time=created,
                        updated_time=created,
                    )
                )
                # 记一条余额流水：金额为负，表示支出
                self._add_log(
                    session,
                    user_id=request.sender_id,
                    amount=-total_amount,
                    kind=BalanceLogType.SEND,
                    red_packet_id=red_packet_id,
                    at=created,
                )
                # 把拆好的金额写进 Redis 金额池，之后大家就从这里抢
                initialized = await self.redis_store.initialize(red_packet_id, amounts)
                if not initialized:
                    # Redis 写失败就抛错，让整个事务回滚，钱不会被扣走
                    raise RedPacketError(ErrorCode.SYSTEM_ERROR, "红包缓存初始化失败")
                # 写 Outbox 事件：红包创建、消息通知，跟业务数据同事务落库
                self._add_send_events(
                    session,
                    request=request,
                    red_packet_id=red_packet_id,
                    message_id=message_id,
                    created=created,
                )
        except Exception:
            # 任何一步失败：尽量把 Redis 里的半成品清掉，别留下脏池子
            with suppress(Exception):  # 清理失败也不影响把原始异常抛出去
                await self.redis_store.cleanup(red_packet_id)
            if duplicate_key is not None:
                with suppress(Exception):  # 删防重复键，让用户能立刻重试，不用干等 3 秒
                    await self.dedupe_redis.delete(duplicate_key)
            raise  # 原样抛出，交给上层转成错误响应
        return RedPacketSendResponse(red_packet_id=red_packet_id, message_id=message_id)

# 领取红包：查红包 -> 校验权限 -> 防重/抢一份 -> 落库结算 -> 返回结果
    async def receive(self, request: RedPacketReceiveRequest) -> ReceiveResult:
        # 先把红包查出来；查不到就直接返回“不存在”，不抛异常
        packet = await self._packet(request.red_packet_id)
        if packet is None:
            return ReceiveResult(status=RedPacketStatus.NOT_EXIST, message="红包不存在")
        # 校验这个人有没有资格领（单聊看双方、群聊看成员等），没资格直接抛业务异常
        if not await self._can_receive(request.user_id, packet):
            raise self._receive_denied(request.user_id, packet)
        # 红包已经不是“待领取”状态（领完/过期）：先看这个人之前是不是领过
        if packet.status != int(RedPacketStatus.NOT_COMPLETED):
            previous = await self.redis_store.previous_amount(
                request.red_packet_id,
                request.user_id,
            )
            if previous is not None:
                # 领过就原样告诉他“已经领过了”，金额用当时领到的
                return ReceiveResult(
                    status=RedPacketStatus(packet.status),
                    message="您已经领取过该红包了",
                    amount=to_yuan(previous),
                )
            # 没领过，就按红包当前状态返回“已抢完/已过期”这类终态提示
            return self._terminal_result(packet.status)

        # 红包还能领：走 Redis 原子脚本，查重 + 弹一份金额 + 写领取记录
        claim = await self.redis_store.claim(request.red_packet_id, request.user_id)
        if claim.code == -2:
            # Redis 池子空了，但数据库状态可能还没更新，重新查一次再给终态
            current = await self._packet(request.red_packet_id)
            return self._terminal_result(
                current.status if current is not None else int(RedPacketStatus.NOT_EXIST)
            )
        # 走到这里说明领到了（或之前领过），金额一定存在
        assert claim.amount is not None  # 断言：认领的金额不为空，不成立就报错
        # 把这次领取真正落库：插领取记录、给对方加余额、更新红包状态（内部幂等）
        # 返回 (实际入账金额或 None, 红包最新状态)
        amount, status = await self._settle_claim(
            red_packet_id=request.red_packet_id,
            user_id=request.user_id,
            amount=claim.amount,
        )
        if status is not RedPacketStatus.NOT_COMPLETED and amount is None:
            # 红包已到终态且这次没有实际入账（比如并发下已经被处理过），清掉 Redis 残留
            await self.redis_store.cleanup(request.red_packet_id)
            return self._terminal_result(int(status))
        if claim.code == -1:
            # -1 是重复领取：结算多半没实际入账，金额用 Redis 里的旧值兜底
            return ReceiveResult(
                status=status,
                message="您已经领取过该红包了",
                amount=to_yuan(amount or claim.amount),
            )
        # 正常领取成功
        return ReceiveResult(
            status=status,
            message="恭喜您，领取成功",
            amount=to_yuan(amount or claim.amount),
        )

    # 过期一个红包：锁行 -> 确认真的该过期 -> 退款 + 改状态 -> 清 Redis
    # 返回 True 表示这次确实把它结算成“过期”了；False 表示没动它
    async def expire(self, red_packet_id: int, *, at: datetime | None = None) -> bool:
        current = at or now()  # at 是给测试注入时间用的，不传就取当前时间
        expired = False
        # 打开会话并开启事务：正常退出自动提交，抛异常自动回滚
        async with self.sessions() as session, session.begin():
            # 锁住红包行，防止和“领取结算”同时改同一个红包
            packet = await session.scalar(
                select(RedPacket).where(RedPacket.red_packet_id == red_packet_id).with_for_update()
            )
            if (
                    packet is None  # 红包不存在
                    or packet.status != int(RedPacketStatus.NOT_COMPLETED)  # 已经领完/已过期，不用再处理
                    or (packet.expires_at is not None and packet.expires_at > current)  # 还没到过期时间
            ):
                return False
            # 真正干活：把没领完的钱退给发送人，状态改成 EXPIRED
            await self._expire_locked(session, packet, current)
            expired = True
        # Redis 清理放在事务提交之后：数据库确认过期了，才去删缓存
        if expired:
            await self.redis_store.cleanup(red_packet_id)
        return expired

    # 消费“红包被领取”事件时的结算入口：把事件里的领取结果落到数据库
    # 内部 _settle_claim 是幂等的，重复消费同一条事件不会重复加钱
    async def settle_event(self, event: RedPacketReceived) -> None:
        await self._settle_claim(
            red_packet_id=event.red_packet_id,
            user_id=event.user_id,
            amount=event.received_amount,
        )

    # 清理“已经领完”的红包缓存：只有数据库确认 COMPLETED 才删 Redis
    # 避免把还在可领状态的红包池子、领取记录误删
    async def cleanup_completed(self, red_packet_id: int) -> bool:
        packet = await self._packet(red_packet_id)
        if packet is None or packet.status != int(RedPacketStatus.COMPLETED):
            return False
        await self.redis_store.cleanup(red_packet_id)
        return True

    # 对账补偿：Redis 里“已经领了”但数据库还没落账的，补做结算
    # 典型场景：用户抢到了钱，但落库那一步因为进程崩溃/异常没完成
    async def reconcile_claims(self, *, limit: int) -> int:
        async with self.sessions() as session:  # 开一个数据库会话，用完自动关闭
            # 只挑还没完成的红包，一次最多处理 limit 个，按创建时间从早到晚
            packet_ids = (
                await session.scalars(
                    select(RedPacket.red_packet_id)
                    .where(RedPacket.status == int(RedPacketStatus.NOT_COMPLETED))
                    .order_by(RedPacket.created_time)
                    .limit(limit)
                )
            ).all()
        settled = 0
        for red_packet_id in packet_ids:
            # Redis 的领取记录就是“谁该拿多少钱”的依据
            records = await self.redis_store.records(red_packet_id)
            for user_id, amount in records.items():
                # 先看数据库里有没有领取记录，用来统计“这次新补了几条”
                before = await self._receipt_exists(red_packet_id, user_id)
                # 幂等结算：已有记录不会重复入账；已过期会被转成退款处理
                await self._settle_claim(
                    red_packet_id=red_packet_id,
                    user_id=user_id,
                    amount=amount,
                )
                # 只统计“之前不存在”的；已经存在的不算新增
                settled += int(not before)
        return settled

    # 从数据库兜底扫过期红包：防止 Redis 到期队列丢数据（比如 Redis 重启）
    # 返回本轮真正结算成“过期”的数量
    async def expire_due_from_database(
            self,
            *,  # 星号后面的参数只能按名字传
            limit: int,
            at: datetime | None = None,
    ) -> int:
        current = at or now()  # at 是给测试注入时间用的
        async with self.sessions() as session:  # 开一个数据库会话，用完自动关闭
            # 找“还没完成 + 已经过了 expires_at”的，过期越早越先处理，一次最多 limit 个
            packet_ids = (
                await session.scalars(
                    select(RedPacket.red_packet_id)
                    .where(
                        RedPacket.status == int(RedPacketStatus.NOT_COMPLETED),
                        RedPacket.expires_at.is_not(None),
                        RedPacket.expires_at <= current,
                    )
                    .order_by(RedPacket.expires_at)
                    .limit(limit)
                )
            ).all()
        expired = 0
        for red_packet_id in packet_ids:
            # 每条走独立的 expire 事务：锁行、退款、提交，互不影响
            expired += int(await self.expire(red_packet_id, at=current))
        return expired

    # 红包基本信息：只给“红包本身”的字段，不带领取人昵称头像
    async def basic(self, red_packet_id: int, *, viewer_id: int) -> RedPacketBasic:
        # 先查红包并校验当前用户能不能看（看不到会直接抛错）
        packet = await self._visible_packet(red_packet_id, viewer_id)
        # 再统计已领份数和已领金额（是全量统计，不分页）
        count, amount = await self._received_totals(red_packet_id)
        return RedPacketBasic(
            red_packet_id=packet.red_packet_id,
            red_packet_type=RedPacketType(packet.red_packet_type),  # 库里是 int，转成枚举
            total_amount=to_yuan(packet.total_amount),  # 库里存分，接口给元
            total_count=packet.total_count,
            received_count=count,
            received_amount=to_yuan(amount),
            status=RedPacketStatus(packet.status),  # int 转枚举
            created_time=to_wire_time(packet.created_time),  # datetime 转前端要的字符串
        )

    # 查询用户余额（单位分）：没有余额记录（从没发过/领过红包）时按 0 处理
    async def balance(self, user_id: int) -> int:
        async with self.sessions() as session:  # 开一个数据库会话，用完自动关闭
            fen = await session.scalar(  # 只取余额这一列，不整行加载
                select(UserBalance.balance).where(UserBalance.user_id == user_id)
            )
        return int(fen or 0)

    # 红包详情：基本信息 + 发送人昵称头像 + 一页领取记录
    async def detail(
            self,
            red_packet_id: int,
            *,  # 星号后面的参数只能按名字传
            viewer_id: int,
            page_num: int,
            page_size: int,
    ) -> RedPacketDetail:
        packet = await self._visible_packet(red_packet_id, viewer_id)  # 同样先校验可见性
        async with self.sessions() as session:  # 开一个数据库会话，用完自动关闭
            # 领取记录分页：最新的排在前面；同一时间的再按接收人ID排，保证翻页顺序稳定
            records = (
                await session.scalars(
                    select(RedPacketReceive)
                    .where(RedPacketReceive.red_packet_id == red_packet_id)  # 只看这个红包的领取记录
                    .order_by(RedPacketReceive.received_at.desc(), RedPacketReceive.receiver_id)
                    .offset((page_num - 1) * page_size)  # 跳过前面几页
                    .limit(page_size)  # 最多取一页
                )
            ).all()
        # 注意：这两个数是“整个红包”的已领统计，不是当前这一页的合计
        received_count, received_amount = await self._received_totals(red_packet_id)
        # 把“发送人 + 本页所有领取人”的ID收进集合，set 会自动去重
        user_ids = {packet.sender_id, *(record.receiver_id for record in records)}
        # 一次性批量查用户信息，避免在循环里一个个查（N+1 问题）
        infos = await self.users.users(user_ids)
        sender = infos.get(packet.sender_id)  # 发送人信息，查不到就是 None
        return RedPacketDetail(
            red_packet_id=packet.red_packet_id,
            red_packet_type=RedPacketType(packet.red_packet_type),
            total_amount=to_yuan(packet.total_amount),
            total_count=packet.total_count,
            received_count=received_count,
            received_amount=to_yuan(received_amount),
            status=RedPacketStatus(packet.status),
            created_time=to_wire_time(packet.created_time),
            sender_id=packet.sender_id,
            sender_nickname=sender.nickname if sender else None,  # 查不到就给 None，不让接口报错
            sender_avatar=sender.avatar if sender else None,
            session_id=packet.session_id,
            session_type=SessionType(packet.session_type),
            red_packet_wrapper_text=packet.red_packet_wrapper_text,
            receive_records=[
                RedPacketReceiveRecord(  # 把每条领取记录转成前端要的结构
                    receiver_id=record.receiver_id,
                    receiver_nickname=(
                        # 用户信息查得到就用昵称；对方注销/查不到就给 None
                        infos[record.receiver_id].nickname if record.receiver_id in infos else None
                    ),
                    receiver_avatar=(
                        # 同理，头像查不到就给 None
                        infos[record.receiver_id].avatar if record.receiver_id in infos else None
                    ),
                    amount=to_yuan(record.amount),  # 分转元
                    received_at=to_wire_time(record.received_at),  # 时间转字符串
                )
                for record in records
            ],
        )


    # 发送前校验：先查参数范围，再查用户状态，最后查单聊/群聊权限
    async def _validate_send(self, request: RedPacketSendRequest) -> None:
        # 这条消息必须是红包消息（接口只收 type=3 的消息）
        if request.type is not MessageType.RED_PACKET:
            raise RedPacketError(ErrorCode.PARAMS_ERROR, "红包消息类型必须为3")
        # 元换成分，后面所有金额比较都用“分”
        total_amount = to_fen(request.body.total_amount)
        # 金额要能塞进 BIGINT（2^63-1），否则数据库存不下
        if total_amount > 2**63 - 1:
            raise RedPacketError(ErrorCode.PARAMS_ERROR, "红包金额超出范围")
        # 份数上限 1 万，防止一个红包拆出天量记录
        if request.body.total_count > 10_000:
            raise RedPacketError(ErrorCode.PARAMS_ERROR, "红包数量超出范围")
        # 文案列是 VARCHAR(255)，超了数据库会截断/报错，提前拦
        if (
            request.body.red_packet_wrapper_text is not None
            and len(request.body.red_packet_wrapper_text) > 255
        ):
            raise RedPacketError(ErrorCode.PARAMS_ERROR, "红包文案过长")
        # client_message_id 列是 VARCHAR(128)，同理
        if request.client_message_id is not None and len(request.client_message_id) > 128:
            raise RedPacketError(ErrorCode.PARAMS_ERROR, "clientMessageId过长")
        # 每份至少 1 分，总额比份数还少就分不出来
        if total_amount < request.body.total_count:
            raise RedPacketError(
                ErrorCode.PARAMS_ERROR,
                "红包总金额不能少于红包数量（每个红包至少1分）",
            )
        # 平均每份不能超过 200 元（20000 分），防止单个红包金额过大
        if total_amount > request.body.total_count * 20_000:
            raise RedPacketError(ErrorCode.PARAMS_ERROR, "单个红包金额不能超过200元")
        # 先查发送者状态：不存在 / 被封禁 / 已注销都不让发
        state = await self.users.user_state(request.sender_id)
        if state is None:
            raise RedPacketError(ErrorCode.NOT_FOUND_ERROR, "发送者用户不存在")
        if state is UserState.BANNED:
            raise RedPacketError(ErrorCode.SENDER_DISABLED, "您的账号已被封禁，无法发送红包")
        if state is UserState.CANCELLED:
            raise RedPacketError(ErrorCode.SENDER_DISABLED, "您的账号已注销，无法发送红包")
        # 单聊红包：必须指定接收人，而且只能是普通红包
        if request.session_type is SessionType.DIRECT:
            if request.receiver_id is None:
                raise RedPacketError(ErrorCode.PARAMS_ERROR, "单聊接收者ID为空")
            if request.body.red_packet_type is not RedPacketType.NORMAL:
                raise RedPacketError(ErrorCode.REDPACKET_SINGLE_ONLY_NORMAL, "单聊只能发送普通红包")
            # 接收人也要存在且状态正常
            receiver_state = await self.users.user_state(request.receiver_id)
            if receiver_state is None:
                raise RedPacketError(ErrorCode.NOT_FOUND_ERROR, "接收者用户不存在")
            if receiver_state is not UserState.NORMAL:
                raise RedPacketError(ErrorCode.RECEIVER_DISABLED, "接收者账号异常")
            # 再让用户服务校验一遍单聊关系（好友/拉黑/会话是否有效等）
            # 返回 (是否允许, 错误码, 提示文案)；不允许就把对方的错误原样抛出去
            allowed, code, message = await self.users.validate_direct(
                sender_id=request.sender_id,
                receiver_id=request.receiver_id,
                session_id=request.session_id,
            )
            if not allowed:
                raise RedPacketError(code or ErrorCode.VALIDATION_FAILED, message or "消息校验失败")
        # 群红包：不认单个接收人，重点校验“是不是群成员 + 份数别超群人数”
        elif request.session_type is SessionType.GROUP:
            # 群红包的接收人没有意义，传了也清掉，免得后面误用
            request.receiver_id = None
            if not await self.users.group_membership(request.sender_id, request.session_id):
                raise RedPacketError(ErrorCode.NOT_GROUP_MEMBER, "您不是该群成员，无法发送红包")
            member_count = await self.users.group_member_count(request.session_id)
            # 份数比群人数多，注定有人领不到，直接拒绝并告诉他当前人数
            if request.body.total_count > member_count:
                raise RedPacketError(
                    ErrorCode.REDPACKET_COUNT_EXCEED_MEMBERS,
                    f"红包数量不能超过群成员数量（当前群成员数：{member_count}）",
                )
        else:
            # 其他会话类型（比如系统会话）不支持发红包
            raise RedPacketError(ErrorCode.PARAMS_ERROR, "红包仅支持单聊或群聊")

# 是否可以领取红包
    async def _can_receive(self, user_id: int, packet: RedPacket) -> bool:
        if packet.session_type == int(SessionType.DIRECT):
            return user_id == packet.receiver_id
        return await self.users.group_membership(user_id, packet.session_id)

    # 领不了时的具体原因
    @staticmethod  # 静态方法: 不需要 self
    # 领不了时的具体原因
    def _receive_denied(user_id: int, packet: RedPacket) -> RedPacketError:
        if packet.session_type != int(SessionType.DIRECT):
            code = ErrorCode.REDPACKET_NOT_IN_CONVERSATION  # 码: 不在该会话中
        elif user_id == packet.sender_id:
            code = ErrorCode.REDPACKET_SENDER_CANNOT_RECEIVE  # 码: 不能领自己发的
        else:
            code = ErrorCode.REDPACKET_NOT_THE_RECEIVER  # 码: 不是发给你的
        return RedPacketError(code, error_message(code))

    # 结算领取
    async def _settle_claim(
        self,
        *,  # 星号后面的参数只能按名字传
        red_packet_id: int,
        user_id: int,
        amount: int,
    ) -> tuple[int | None, RedPacketStatus]:
        current = now()
        # 开数据库会话 session, 再开启事务(出错自动回滚)
        async with self.sessions() as session, session.begin():
            packet = await session.scalar(
                select(RedPacket).where(RedPacket.red_packet_id == red_packet_id).with_for_update()
            )
            if packet is None:
                return None, RedPacketStatus.NOT_EXIST
            existing = await session.scalar(
                select(RedPacketReceive).where(
                    RedPacketReceive.red_packet_id == red_packet_id,
                    RedPacketReceive.receiver_id == user_id,
                )
            )
            if existing is not None:
                return existing.amount, RedPacketStatus(packet.status)
            if packet.status != int(RedPacketStatus.NOT_COMPLETED):
                return None, RedPacketStatus(packet.status)
            if packet.expires_at is not None and packet.expires_at <= current:
                await self._expire_locked(session, packet, current)
                return None, RedPacketStatus.EXPIRED
            received_amount = int(
                await session.scalar(
                    select(func.coalesce(func.sum(RedPacketReceive.amount), 0)).where(
                        RedPacketReceive.red_packet_id == red_packet_id
                    )
                )
                or 0
            )
            received_count = int(
                await session.scalar(
                    select(func.count())
                    .select_from(RedPacketReceive)  # 从 红包领取 里查
                    .where(RedPacketReceive.red_packet_id == red_packet_id)  # 筛选条件, 再取 红包ID
                )
                or 0
            )
            if received_amount + amount > packet.total_amount:
                # 红包金额校验失败
                raise RedPacketError(ErrorCode.SYSTEM_ERROR, "红包金额校验失败")
            session.add(  # 放进会话, 提交时写库
                RedPacketReceive(
                    red_packet_receive_id=self.ids.next_id(),
                    red_packet_id=red_packet_id,
                    receiver_id=user_id,
                    amount=amount,
                    received_at=current,
                    created_time=current,
                    updated_time=current,
                )
            )
            await self._credit(session, user_id, amount, current)
            self._add_log(  # 增加日志
                session,
                user_id=user_id,
                amount=amount,
                kind=BalanceLogType.RECEIVE,
                red_packet_id=red_packet_id,
                at=current,
            )
            receive_event = RedPacketReceived(
                user_id=user_id,
                red_packet_id=red_packet_id,
                received_amount=amount,
                receive_time=int(current.timestamp() * 1000),
            )
            add_event(  # 写入 Outbox 事件(与业务同事务)
                session,
                event_id=f"rp-receive:{red_packet_id}:{user_id}",
                aggregate_id=red_packet_id,
                event_type="RedPacketReceived",
                topic=str(KafkaTopic.RED_PACKET_RECEIVE),
                key=str(red_packet_id),
                payload=receive_event.to_wire(),
            )
            # Redis pool order and MySQL settlement order differ under concurrency.
            # Only locked, authoritative MySQL state can decide completion.
            # 是否已领完: 已领份数 + 1 等于 包的总份数
            is_completed = received_count + 1 == packet.total_count
            if is_completed:
                if received_amount + amount != packet.total_amount:
                    # 红包资金分配不守恒
                    raise RedPacketError(ErrorCode.SYSTEM_ERROR, "红包资金分配不守恒")
                packet.status = int(RedPacketStatus.COMPLETED)
                packet.updated_time = current
                completed_event = RedPacketCompleted(red_packet_id=red_packet_id)
                add_event(  # 写入 Outbox 事件(与业务同事务)
                    session,
                    event_id=f"rp-complete:{red_packet_id}",
                    aggregate_id=red_packet_id,
                    event_type="RedPacketCompleted",
                    topic=str(KafkaTopic.RED_PACKET_COMPLETED),
                    key=str(red_packet_id),
                    payload=completed_event.to_wire(),
                )
                return amount, RedPacketStatus.COMPLETED
            return amount, RedPacketStatus.NOT_COMPLETED

# 过期结算：把没领完的钱退给发送人，并把红包标成“过期”
    # 方法名带 _locked：调用前必须已经锁住这个红包行（SELECT ... FOR UPDATE），
    # 这里不再重复加锁，由调用方保证事务还没结束
    async def _expire_locked(
        self,
        session: AsyncSession,
        packet: RedPacket,
        current: datetime,
    ) -> None:
        # 算一下已经领走多少：一条记录都没有时 SUM 返回 NULL，用 coalesce 兜底成 0
        received = int(
            await session.scalar(
                select(func.coalesce(func.sum(RedPacketReceive.amount), 0)).where(
                    RedPacketReceive.red_packet_id == packet.red_packet_id
                )
            )
            or 0
        )
        # 剩下的就是该退的钱：总金额 - 已领金额
        refund = packet.total_amount - received
        if refund < 0:
            # 已领金额竟然比总额还多，说明账已经乱了，直接报系统错误
            raise RedPacketError(ErrorCode.SYSTEM_ERROR, "红包资金对账失败")
        if refund:
            # 还有剩钱：原路退回发送人余额
            await self._credit(session, packet.sender_id, refund, current)
            # 记一条退款流水；refund 为 0 时不用记，也没钱可退
            self._add_log(
                session,
                user_id=packet.sender_id,
                amount=refund,
                kind=BalanceLogType.REFUND,
                red_packet_id=packet.red_packet_id,
                at=current,
            )
        # 把红包状态改成“过期”，更新时间也刷新一下
        packet.status = int(RedPacketStatus.EXPIRED)
        packet.updated_time = current

    # 给余额加钱：有账户就加，没账户就顺手建一个（MySQL 的原子 upsert）
    async def _credit(
        self,
        session: AsyncSession,
        user_id: int,
        amount: int,
        current: datetime,
    ) -> None:
        # 先按“插入”来拼：用户还没有余额记录时，就插一条 balance=amount 的新行
        statement = mysql_insert(UserBalance).values(
            user_id=user_id,
            balance=amount,
            created_time=current,
            updated_time=current,
        )
        # 如果主键已存在（用户有账户了），就改成 balance = balance + amount
        # “判断有没有账户 + 加钱”在数据库里一次完成，并发下也不会丢更新
        await session.execute(
            statement.on_duplicate_key_update(
                balance=UserBalance.balance + amount,
                updated_time=current,
            )
        )

    # 记一条余额流水：只往 session 里 add，等外层事务一起提交
    def _add_log(
        self,
        session: AsyncSession,
        *,  # 星号后面的参数只能按名字传
        user_id: int,
        amount: int,
        kind: BalanceLogType,
        red_packet_id: int,
        at: datetime,
    ) -> None:
        session.add(  # 放进会话, 提交时写库
            BalanceLog(
                balance_log_id=self.ids.next_id(),  # 流水ID：雪花ID
                user_id=user_id,  # 谁的余额变了
                amount=amount,  # 正数入账、负数支出，由调用方传进来
                type=int(kind),  # 流水类型：发红包/领红包/退款，库里是 TINYINT
                related_id=red_packet_id,  # 关联红包ID；配合 (user_id,type,related_id) 唯一约束防重复记账
                created_time=at,  # 用同一个业务时间，保证一笔事务里的时间一致
                updated_time=at,
            )
        )
# 写发送红包时要发的消息事件：一条“聊天消息”存库+推送，一条“红包创建”事件
    # 全部通过 Outbox 跟业务数据同事务落库，提交后再由发布器发 Kafka
    def _add_send_events(
        self,
        session: AsyncSession,
        *,  # 星号后面的参数只能按名字传
        request: RedPacketSendRequest,
        red_packet_id: int,
        message_id: int,
        created: datetime,
    ) -> None:
        # 先组装一条“聊天消息”：红包在会话里就是一条 type=RED_PACKET 的消息
        message = MessageRequest(
            session_id=request.session_id,  # 消息发到哪个会话
            receiver_id=request.receiver_id,  # 接收人；群聊时是 None（前面校验时已清空）
            sender_id=request.sender_id,  # 发送人
            type=MessageType.RED_PACKET,  # 消息类型：红包
            session_type=request.session_type,  # 会话类型：单聊/群聊
            created_time=int(created.timestamp() * 1000),  # 毫秒时间戳，跟客户端统一
            message_id=message_id,  # 服务端分配的消息ID
            body=MessageBody(
                red_packet_id=str(red_packet_id),  # 消息体里带红包ID，点开才能查详情
                red_packet_wrapper_text=request.body.red_packet_wrapper_text,  # 红包上的祝福文案
            ),
            client_message_id=request.client_message_id,  # 客户端消息ID，方便前端去重/对账
        )
        # 转成可 JSON 序列化的 dict；exclude_none 去掉空字段（群聊的 receiver_id 等），payload 更小
        payload = message.to_wire(exclude_none=True)
        # 同一条消息要发两个 topic：
        #   store：给离线数据服务落库
        #   push ：给实时服务推给在线用户
        # key 决定分区：store 不关心顺序用 None；push 用 session_id，保证同一会话有序
        for suffix, topic, key in (
            ("store", KafkaTopic.STORE, None),
            ("push", KafkaTopic.PUSH, str(request.session_id)),
        ):
            add_event(  # 写进 Outbox，跟红包记录同事务提交
                session,
                event_id=f"rp-{suffix}:{red_packet_id}",  # 同一红包两个事件ID不同，避免主键冲突
                aggregate_id=red_packet_id,
                event_type="RedPacketMessage",
                topic=str(topic),
                key=key,
                payload=payload,
            )
        # 再记一条“红包创建成功”的领域事件，给其他业务（统计、风控等）用
        created_event = RedPacketCreated(
            red_packet_id=red_packet_id,
            create_time=int(created.timestamp() * 1000),
        )
        add_event(  # 同样进 Outbox，跟业务数据一起提交
            session,
            event_id=f"rp-created:{red_packet_id}",  # 一个红包只创建一次
            aggregate_id=red_packet_id,
            event_type="RedPacketCreated",
            topic=str(KafkaTopic.RED_PACKET_CREATION),
            key=str(red_packet_id),
            payload=created_event.to_wire(),
        )

    # 按主键查红包：开一个短会话，查完自动关闭
    async def _packet(self, red_packet_id: int) -> RedPacket | None:
        async with self.sessions() as session:  # 开一个数据库会话，用完自动关闭
            return await session.get(RedPacket, red_packet_id)

    # 是否领取过
    async def _receipt_exists(self, red_packet_id: int, user_id: int) -> bool:
        async with self.sessions() as session:  # 开一个数据库会话, 用完自动关闭
            return (
                    await session.scalar(
                        select(RedPacketReceive.red_packet_receive_id).where(
                            RedPacketReceive.red_packet_id == red_packet_id,
                            RedPacketReceive.receiver_id == user_id,
                        )
                    )
                    is not None
            )

    # 查红包并校验“当前用户能不能看”；看不到直接抛业务异常
    # 注意这里只管“查看权限”，红包是不是领完/过期，由 receive 那边另外判断
    async def _visible_packet(self, red_packet_id: int, viewer_id: int) -> RedPacket:
        packet = await self._packet(red_packet_id)  # 按主键查红包
        if packet is None:
            raise RedPacketError(ErrorCode.NOT_FOUND_ERROR, "红包不存在")
        # 单聊：只允许发送人/接收人看；群聊：去用户服务查是不是群成员
        if not await can_access_packet(
                self.users,
                user_id=viewer_id,
                sender_id=packet.sender_id,
                receiver_id=packet.receiver_id,
                session_id=packet.session_id,
                session_type=packet.session_type,
        ):
            raise RedPacketError(ErrorCode.NO_AUTH_ERROR, "无权查看该红包")
        return packet  # 校验通过，把红包原样还给调用方

    # 一次性拿到“已领份数 + 已领金额”
    async def _received_totals(self, red_packet_id: int) -> tuple[int, int]:
        async with self.sessions() as session:  # 开一个数据库会话，用完自动关闭
            # 两个聚合放在同一条 SQL 里：少一次网络往返，也保证是同一时刻的数据
            row = (
                await session.execute(
                    select(
                        func.count(RedPacketReceive.red_packet_receive_id),  # 已经领了几份
                        func.coalesce(func.sum(RedPacketReceive.amount), 0),  # 已经领走多少钱（没人领时兜成 0）
                    ).where(RedPacketReceive.red_packet_id == red_packet_id)
                )
            ).one()  # 聚合查询没有 group by，必定只有一行，直接取
        return int(row[0]), int(row[1])  # 转成 Python 整数再返回
    # 把“不能正常领取”的状态翻译成给前端的提示（不带金额）
    @staticmethod  # 静态方法：不需要 self
    def _terminal_result(status: int) -> ReceiveResult:
        # 数据库里存的是 int，先转成枚举再查文案
        normalized = RedPacketStatus(status)
        messages = {
            RedPacketStatus.NOT_EXIST: "红包不存在",
            RedPacketStatus.NOT_COMPLETED: "红包暂时无法领取",  # 兜底文案，正常流程不会走到这里
            RedPacketStatus.COMPLETED: "红包已被领完",
            RedPacketStatus.EXPIRED: "红包已过期",
        }
        # 统一返回：只有状态和提示，没有 amount
        return ReceiveResult(status=normalized, message=messages[normalized])


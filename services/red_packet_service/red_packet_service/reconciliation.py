"""Ledger reconciliation and its metrics."""
# 红包对账：把“红包应该有多少钱”和“领取表、余额流水里实际记了多少”对一遍
# 对不上就记指标，方便告警和排查；这里只检查，不会自动改数据

from dataclasses import dataclass  # 数据类：用来定义对账结果

from xunzhou.contracts.enums import BalanceLogType, RedPacketStatus  # 流水类型、红包状态
from prometheus_client import Counter, Gauge  # Prometheus 指标：仪表盘（Gauge）/ 计数器（Counter）
from sqlalchemy import func, select  # SQL 聚合函数、查询

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker  # 异步会话 / 会话工厂

from red_packet_service.storage.models import BalanceLog, RedPacket, RedPacketReceive  # 红包、领取、余额流水三张表

# 最近一次对账的差额（单位：分）；正常应该是 0
RECONCILIATION_DIFFERENCE = Gauge(
    "red_packet_reconciliation_difference_fen",
    "Last red packet reconciliation difference in fen",
)
# 对账失败次数；每次发现 valid=False 就 +1
RECONCILIATION_FAILURES = Counter(
    "red_packet_reconciliation_failures_total",
    "Red packet reconciliation failures",
)

# 单个红包的对账结果：把各项金额摊开，方便看是哪一项对不上
@dataclass(frozen=True, slots=True)  # 数据类：自动生成构造方法；frozen 不可改，slots 省内存
class ReconciliationResult:
    red_packet_id: int  # 红包ID
    total_amount: int  # 红包总金额（分）
    received_amount: int  # 领取表里已领走的总金额
    refund_amount: int  # 余额流水里的退款总额
    unresolved_amount: int  # 还没结算的金额：未完成红包里没被领走的部分
    difference: int  # 差额，正常必须是 0
    valid: bool  # 这次对账是否通过

# 红包金额对账器
class Reconciler:
    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:  # 构造方法：存会话工厂
        self.sessions = sessions

    # 核对一个红包：总额、领取记录、余额流水三者能不能对上
    async def audit(self, red_packet_id: int) -> ReconciliationResult:
        async with self.sessions() as session:  # 开一个数据库会话，用完自动关闭
            packet = await session.get(RedPacket, red_packet_id)
            if packet is None:
                raise LookupError("red packet does not exist")  # 红包不存在，没法对账

            # 领取表里的“已领总金额”和“已领份数”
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
                    .select_from(RedPacketReceive)  # 从领取记录表里数
                    .where(RedPacketReceive.red_packet_id == red_packet_id)  # 只数这个红包的
                )
                or 0
            )
            # 余额流水里的三类金额：领红包入账、退款、发红包扣款
            receive_ledger = await self._ledger_sum(session, red_packet_id, BalanceLogType.RECEIVE)
            refund = await self._ledger_sum(session, red_packet_id, BalanceLogType.REFUND)
            sent = await self._ledger_sum(session, red_packet_id, BalanceLogType.SEND)

        # 未结算金额：红包还没结束时，没被领走的那部分还留在红包里，所以算未结算
        # 红包到了终态（领完/过期）后，这部分要么被领走、要么已退款，未结算应归 0
        unresolved = (
            packet.total_amount - received_amount
            if packet.status == int(RedPacketStatus.NOT_COMPLETED)
            else 0
        )
        # 对账核心公式：总额 = 已领 + 已退 + 还没结算的，差额必须为 0
        difference = packet.total_amount - received_amount - refund - unresolved
        valid = (
            difference == 0  # 金额守恒
            and sent == -packet.total_amount  # 发送人流水必须正好扣了总金额（负数）
            and receive_ledger == received_amount  # 领取表和余额流水的入账金额要一致
            and 0 <= received_count <= packet.total_count  # 领取份数不能为负、不能超过总份数
            and not (
                packet.status == int(RedPacketStatus.COMPLETED)  # 已领完的红包
                and (received_count != packet.total_count or received_amount != packet.total_amount)
            )  # 领完就必须“份数全领、金额全领”
            and not (
                packet.status == int(RedPacketStatus.EXPIRED)  # 已过期的红包
                and refund != packet.total_amount - received_amount
            )  # 过期就必须把“没领走的钱”一分不少退掉
        )
        RECONCILIATION_DIFFERENCE.set(abs(difference))  # 指标记录最近一次差额的绝对值
        if not valid:
            RECONCILIATION_FAILURES.inc()  # 对账失败计数 +1
        return ReconciliationResult(
            red_packet_id,
            packet.total_amount,
            received_amount,
            refund,
            unresolved,
            difference,
            valid,
        )

    # 按“业务ID + 流水类型”汇总余额流水金额
    @staticmethod  # 静态方法：不需要 self
    async def _ledger_sum(
        session: AsyncSession,
        red_packet_id: int,
        kind: BalanceLogType,
    ) -> int:
        return int(
            await session.scalar(
                select(func.coalesce(func.sum(BalanceLog.amount), 0)).where(
                    BalanceLog.related_id == red_packet_id,  # 只看这个红包相关的流水
                    BalanceLog.type == int(kind),  # 再看指定类型：SEND / RECEIVE / REFUND
                )
            )
            or 0
        )
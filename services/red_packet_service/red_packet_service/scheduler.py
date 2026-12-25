"""Expiry scheduler for red packets."""
# 红包过期调度器：定期从 Redis 到期队列领一批红包，把“过期事件”发到 Kafka
# 真正标记过期、退款的处理在消费这个事件的 worker 里，这里只负责“到点通知”

import time  # 取当前毫秒时间戳

from xunzhou.contracts.events import serialize_red_packet_expiration  # 把红包ID序列化成事件的字节

from xunzhou.contracts.events.topics import KafkaTopic  # Kafka 主题常量

from red_packet_service.redis_store import RedPacketRedis  # 到期队列 / 处理中队列的 Redis 操作
from red_packet_service.workers import ProducerPort  # 生产者接口（Kafka 或测试假实现）

# 到期红包调度：领一批到期的，逐条投递过期事件
class ExpirationScheduler:
    def __init__(  # 构造方法: 创建对象时把依赖存起来
        self,
        redis_store: RedPacketRedis,  # 到期队列的读写入口
        producer: ProducerPort,  # 负责发 Kafka 的一方
        *,  # 星号后面的参数只能按名字传
        lease_ms: int,  # 处理租约：领走后多久没完成，就允许别人捡回去
        batch_size: int,  # 一轮最多处理多少个
    ) -> None:
        self.redis_store = redis_store
        self.producer = producer
        self.lease_ms = lease_ms
        self.batch_size = batch_size

    # 跑一轮：领到期红包 -> 逐条发过期事件 -> 成功的 ack，失败的退回队列
    # now_ms 允许外部传入，主要给测试用；不传就取当前时间
    async def run_once(self, *, now_ms: int | None = None) -> int:
        # 当前毫秒时间戳：time.time_ns() 是纳秒，除以 1_000_000 换成毫秒
        current = now_ms if now_ms is not None else time.time_ns() // 1_000_000
        # 从到期队列领一批；它们会被挪进处理中队列，并打上 lease_ms 的租约
        claimed = await self.redis_store.claim_due(
            now_ms=current,
            lease_ms=self.lease_ms,
            limit=self.batch_size,
        )
        published = 0  # 这轮成功发出的数量
        for red_packet_id in claimed:
            try:
                # 发原始字节消息：topic 是“红包过期”，key 用红包ID，保证同一个红包进同一分区
                await self.producer.send_raw(
                    topic=str(KafkaTopic.RED_PACKET_EXPIRATION),
                    key=str(red_packet_id),
                    payload=serialize_red_packet_expiration(red_packet_id),
                )
            except Exception:
                # 发送失败：把红包退回到期队列，等下一轮再试
                await self.redis_store.requeue_expiry(red_packet_id, score_ms=current)
                continue  # 这条没发成功，跳过，继续处理下一个
            # 发送成功：从处理中队列彻底摘掉
            await self.redis_store.acknowledge_expiry(red_packet_id)
            published += 1
        return published  # 返回本轮成功发出的事件数
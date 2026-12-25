"""Manual-commit Kafka loops for OfflineDataService workers."""
# 离线服务消费 Kafka 的“循环”：一条一条拉消息、交给 handler 处理、处理完再手动提交 offset
# 为什么手动提交：只有“处理成功了”才提交，进程崩了没提交，重启后这条消息还会再投一次（至少一次）

import asyncio  # 异步：TaskGroup 用来管理多个消费任务
from collections.abc import Awaitable, Callable  # 类型：异步处理函数

from aiokafka import AIOKafkaConsumer, TopicPartition  # type: ignore[import-untyped]  # Kafka 消费者、分区标识

from aiokafka.structs import OffsetAndMetadata  # type: ignore[import-untyped]  # 提交 offset 时要用的结构

from xunzhou.contracts.events import ConsumerGroup, KafkaTopic  # 消费组、主题常量

from offline_data_service.config import OfflineSettings  # 配置：Kafka 地址、client_id 等

from offline_data_service.workers.handlers import OfflineHandlers  # 真正的业务处理器

# 一个通用的消费循环：给定 topic、消费组、handler，就一直消费下去
async def consume(
    *,
    settings: OfflineSettings,  # 配置：Kafka 地址、client_id
    topic: str,  # 订阅哪个主题
    group_id: str,  # 消费组：同组实例分摊分区
    handler: Callable[[bytes], Awaitable[object]],  # 处理单条消息的异步函数
) -> None:
    consumer = AIOKafkaConsumer(
        topic,  # 订阅的主题
        bootstrap_servers=settings.kafka_bootstrap_servers,  # Kafka 集群地址
        group_id=group_id,  # 消费组 ID
        client_id=f"{settings.kafka_client_id}-{group_id}",  # 客户端名带上组名，日志里好区分
        enable_auto_commit=False,  # 关自动提交：处理成功后才手动提交
        auto_offset_reset="earliest",  # 新消费组没有位点时，从最早的消息开始读
    )
    await consumer.start()  # 连上 Kafka，开始分配分区
    try:
        while True:  # 一直消费，直到被取消或抛异常
            record = await consumer.getone()  # 一次拉一条消息（简单、稳妥，但吞吐一般）
            await handler(record.value)  # 交给业务处理；抛异常就不会往下走
            partition = TopicPartition(record.topic, record.partition)  # 定位这条消息属于哪个分区
            # 提交“下一条要读的位置”：offset + 1 表示这条已经处理完了
            # 只提交这个分区的进度，不会影响别的分区
            await consumer.commit({partition: OffsetAndMetadata(record.offset + 1, "")})
    finally:
        await consumer.stop()  # 不管正常退出还是异常，都关闭消费者、释放连接

# 启动消息存储 Worker：消费 STORE 主题，把消息落库 + 写热缓存
async def run_storage_worker(settings: OfflineSettings, handlers: OfflineHandlers) -> None:
    async with asyncio.TaskGroup() as tasks:  # 任务组：组里任何一个任务挂了，其他任务会被取消
        tasks.create_task(
            consume(
                settings=settings,  # 配置
                topic=KafkaTopic.STORE,  # STORE 主题：实时服务写进来的消息
                group_id=ConsumerGroup.MESSAGE_STORE,  # 固定消费组，保证多实例分摊分区
                handler=handlers.store_message,  # 落库 + 写 Redis
            )
        )

# 启动 Canal CDC Worker：消费数据库变更，补写 Redis 热缓存
async def run_cdc_worker(settings: OfflineSettings, handlers: OfflineHandlers) -> None:
    await consume(
        settings=settings,  # 配置
        topic=settings.canal_cdc_topic,  # Canal 变更主题（可配置）
        group_id="xunzhou-im-canal-cdc-group",  # CDC 专用消费组，和 STORE 互不影响
        handler=handlers.process_canal,  # 只补写 Redis，不落库
    )
"""Idempotent message store and Canal CDC handlers."""
# 离线数据服务的两个“处理器”入口：
#   1. 消费 Kafka STORE 消息：把消息幂等写进 MySQL，同时写进 Redis 热缓存
#   2. 消费 Canal 的 CDC 变更：把数据库 binlog 变化同步成消息
# 目前文件里只有两个小工具函数，真正的 handler 类还没写进来

import time  # 时间：取当前毫秒时间戳
from datetime import datetime  # 解析 "年-月-日 时:分:秒" 这种文本时间

from xunzhou.contracts.enums import MessageType, SessionType  # 消息类型、会话类型枚举
from xunzhou.contracts.events import CanalFlatMessage  # Canal 推过来的扁平化变更消息
from xunzhou.contracts.websocket import (  # WebSocket 消息模型
    MessageRequest,  # 写入时用的请求结构
    MessageResponse,  # 返回/推送用的响应结构
)

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker  # 会话 / 会话工厂

from offline_data_service.integrations.redis import HotMessageStore  # Redis 热消息仓库
from offline_data_service.storage.repository import (  # MySQL 仓储和转换工具
    SHANGHAI,  # 东八区时区
    MessageRepository,  # 消息仓储：store / after
    format_wire_time,  # datetime → 线上时间文本
    message_body_from_stored_content,  # content → MessageBody
)

# 从 Canal 的一行数据里取“必填字段”：没有就报错，别让脏数据继续往下走
def required_row_value(row: dict[str, str | None], name: str) -> str:
    value = row.get(name)  # 取出字段，可能不存在或值为 None
    if value is None:
        # Canal 的数据缺列属于异常情况：直接报错，让这条变更进重试/排查
        raise ValueError(f"Canal message row is missing {name}")
    return value  # 有值就原样返回（类型上已经排除 None）

# 把各种形态的“消息时间”统一转成毫秒时间戳
# 和 repository 里的 parse_wire_time 不同：这里要的是毫秒数，不是 datetime
def wire_created_time_ms(value: int | str | None) -> int:
    if value is None:
        # 没带时间就用当前时间：time_ns() 是纳秒，除以 1_000_000 得到毫秒
        return time.time_ns() // 1_000_000
    if isinstance(value, int) or (isinstance(value, str) and value.isdigit()):
        # 整数、或者纯数字字符串，都当成已经是毫秒时间戳
        return int(value)
    # 其他情况按 "年-月-日 时:分:秒" 解析；先贴上东八区，再转成毫秒
    created_time = datetime.strptime(str(value), "%Y-%m-%d %H:%M:%S")
    return int(created_time.replace(tzinfo=SHANGHAI).timestamp() * 1000)


# 离线消息处理器：一个进程建一个，消费线程共用
class OfflineHandlers:
    # 构造方法：只需要“会话工厂”和“热消息仓库”两样东西
    def __init__(
            self,
            *,
            session_factory: async_sessionmaker[AsyncSession],  # 用来开数据库会话
            hot_store: HotMessageStore,  # 用来写 Redis 热缓存
    ) -> None:
        self._sessions = session_factory  # 存起来，每次处理消息时开新会话
        self._hot = hot_store  # 存起来，落库后写热缓存

    # 处理 Kafka STORE 消息：先落 MySQL，再写 Redis
    async def store_message(self, payload: bytes | str) -> bool:
        # Kafka 里的消息是 JSON，直接校验并转成 MessageRequest
        message = MessageRequest.model_validate_json(payload)
        if message.message_id is None:
            # STORE 消息必须带服务端生成的消息 ID，没有就是上游出错了
            raise ValueError("store-topic messageId is required")
        # 开事务写库：repository.store 内部是 ON DUPLICATE KEY，重复消费不会写两行
        async with self._sessions() as session, session.begin():
            stored = await MessageRepository(session).store(message)
        # 下面开始“双写”：把同一条消息也写进 Redis，查最近历史就不用只等 Canal
        # 注意：数据库和 Redis 不在一个事务里，Redis 写失败会抛异常，消息会被重试；
        # 因为两边都幂等（落库有唯一键、Redis 用 member 去重），重试是安全的
        score_ms = wire_created_time_ms(message.created_time)  # 消息时间（毫秒），当 zset 分数
        now_ms = time.time_ns() // 1_000_000  # 当前毫秒，用来裁掉过期热数据
        await self._hot.put(
            # 组装成和实时推送一致的响应结构，再交给热存储
            MessageResponse(
                session_id=message.session_id,  # 哪个会话
                sender_id=message.sender_id,  # 谁发的
                type=message.type,  # 消息类型
                session_type=message.session_type,  # 单聊/群聊
                # 把毫秒时间转成 datetime，再格式化成统一的 "年-月-日 时:分:秒"
                created_time=format_wire_time(datetime.fromtimestamp(score_ms / 1000, SHANGHAI)),
                message_id=message.message_id,  # 服务端消息 ID
                client_message_id=message.client_message_id,  # 客户端消息 ID
                body=message.body,  # 消息体原样带上
            ),
            score_ms=score_ms,  # zset 分数 = 消息时间
            now_ms=now_ms,  # 用当前时间做过期裁剪
        )
        return stored  # 落库结果（当前实现基本恒为 True）

    # process_canal就是：数据库里新增了一条消息，它负责把这条消息抄一份到 Redis。
    # 处理 Canal CDC：数据库有新的 message INSERT 时，补写 Redis 热缓存
    async def process_canal(self, payload: bytes | str) -> int:
        event = CanalFlatMessage.model_validate_json(payload)  # 解析 Canal 事件
        # 只关心“XunZhouIM 库、message 表、INSERT、并且不是 DDL”的变更
        if (
                event.database.lower() != "xunzhouim"  # 别的库不处理
                or event.table != "message"  # 别的表不处理
                or event.type != "INSERT"  # UPDATE/DELETE 不处理
                or event.is_ddl  # 建表/改表这类 DDL 跳过
        ):
            return 0  # 不匹配就当作处理了 0 条
        stored = 0  # 统计这次写了多少条到热存储
        for row in event.data:  # Canal 一次可能带多行变更，逐行处理
            created_time_value = required_row_value(row, "created_time")  # 必填：创建时间
            created_time = datetime.strptime(created_time_value, "%Y-%m-%d %H:%M:%S")
            # 时间转毫秒，作为 Redis zset 的分数
            score_ms = int(created_time.replace(tzinfo=SHANGHAI).timestamp() * 1000)
            reply_value = row.get("reply_id")  # 回复 ID 可能为空
            message_type = MessageType(int(required_row_value(row, "type")))  # 整数转枚举
            message = MessageResponse(
                session_id=int(required_row_value(row, "session_id")),  # 必填，转 int
                sender_id=int(required_row_value(row, "sender_id")),  # 必填，转 int
                type=message_type,  # 消息类型（已转枚举）
                # 会话类型：数据库存的是整数，转成枚举
                session_type=SessionType(int(required_row_value(row, "session_type"))),
                created_time=created_time_value,  # Canal 给的时间文本直接复用
                message_id=int(required_row_value(row, "message_id")),  # 必填，转 int
                body=message_body_from_stored_content(  # content 还原成消息体
                    message_type=message_type,
                    content=row.get("content"),  # 普通消息是文本；红包是 JSON
                    reply_id=int(reply_value) if reply_value else None,  # 空串当 None
                ),
            )
            await self._hot.put(
                message,
                score_ms=score_ms,  # 按消息时间排序/裁剪
                now_ms=time.time_ns() // 1_000_000,  # 当前毫秒
            )
            stored += 1  # 成功写一条，计数 +1
        return stored  # 返回这次写入的条数
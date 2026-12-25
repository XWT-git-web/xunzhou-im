"""Idempotent message writes and cold message queries."""
# MySQL 冷存储仓储：负责消息幂等落库、历史/离线查询，以及线上时间格式与数据库字段转换

import json  # JSON 处理：红包消息体整段存在 content 里，要解析
from collections.abc import Sequence  # 序列类型：后面批量查询会用
from datetime import datetime  # 日期时间
from typing import Any, cast  # Any 通用类型；cast 给类型检查器“指定类型”
from zoneinfo import ZoneInfo  # 时区：统一按东八区处理

from xunzhou.contracts.enums import MessageType, SessionType  # 消息类型、会话类型枚举
from xunzhou.contracts.websocket import (  # WebSocket 消息模型
    MessageBody,  # 消息体：文本、回复、红包 ID 等
    MessageRequest,  # 请求模型（后面写入会用）
    MessageResponse,  # 响应模型：返回给前端/热存储的统一结构
)
from sqlalchemy import select  # 查询构造器（后面查询会用）
from sqlalchemy.dialects.mysql import insert  # MySQL 方言 INSERT：支持 ON DUPLICATE KEY
from sqlalchemy.engine import CursorResult  # 执行结果：能看影响行数
from sqlalchemy.ext.asyncio import AsyncSession  # 异步会话

from offline_data_service.storage.models import (  # 消息表的 ORM 模型
    MessageModel,
)

SHANGHAI = ZoneInfo("Asia/Shanghai")  # 东八区时区对象，后面反复用

# datetime 转毫秒时间戳：数据库里存的是 naive 时间，默认按东八区理解
def datetime_to_epoch_ms(value: datetime) -> int:
    # 没有时区的（数据库读出来的那种）先贴上东八区；有时区的就转成东八区
    localized = (
        value.replace(tzinfo=SHANGHAI) if value.tzinfo is None else value.astimezone(SHANGHAI)
    )
    # timestamp() 得到秒（带小数），乘 1000 取整数毫秒
    return int(localized.timestamp() * 1000)

# MySQL DATETIME 能表示的范围：1000-01-01 00:00:00 ~ 9999-12-31 23:59:59
# 超出这个范围的毫秒时间戳，统一截断到边界，而不是让数据库报错
_DATABASE_MIN = datetime(1000, 1, 1)  # 下界
_DATABASE_MAX = datetime(9999, 12, 31, 23, 59, 59)  # 上界

# 毫秒时间戳转数据库时间：非法或超出范围就截断到边界
def epoch_ms_to_database(value: int) -> datetime:
    try:
        # 先按秒换算，再按东八区解释，最后去掉时区信息（数据库字段是 naive DATETIME）
        converted = datetime.fromtimestamp(value / 1000, SHANGHAI).replace(tzinfo=None)
    except (OverflowError, OSError, ValueError):
        # 时间戳太大/太小，系统没法表示：正数给上限，负数给下限
        return _DATABASE_MAX if value > 0 else _DATABASE_MIN
    # 即使能转，也再夹一次范围，防止超出 DATETIME 支持区间
    return min(max(converted, _DATABASE_MIN), _DATABASE_MAX)

# 解析“线上时间”：可能是 None、毫秒时间戳、纯数字字符串，或者 "年-月-日 时:分:秒"
# 入库前把线上时间转成数据库时间
def parse_wire_time(value: int | str | None) -> datetime:
    if value is None:
        # 没传时间就当成“现在”，用东八区，去掉时区信息
        return datetime.now(SHANGHAI).replace(tzinfo=None)
    # int 类型，或者全是数字的字符串，都按毫秒时间戳处理
    if isinstance(value, int) or value.isdigit():
        return epoch_ms_to_database(int(value))
    # 其他情况按固定格式解析成 datetime
    return datetime.strptime(value, "%Y-%m-%d %H:%M:%S")

# 从数据库存的 content 还原出消息体
def message_body_from_stored_content(
    *,  # 星号后面的参数只能按名字传
    message_type: MessageType,  # 消息类型：红包和普通消息的存法不一样
    content: str | None,  # 数据库里的 content 字段
    reply_id: int | None,  # 回复的消息 ID
) -> MessageBody:
    """Rebuild MessageBody; RED_PACKET rows store the full body JSON in content."""
    # 红包消息：content 存的是整个消息体的 JSON，直接解析
    if message_type is MessageType.RED_PACKET and content:
        try:
            return MessageBody.model_validate(json.loads(content))
        except (json.JSONDecodeError, ValueError, TypeError):
            # JSON 坏了也不能让接口挂掉，退化成一句 "[红包]" 占位
            return MessageBody(content="[红包]", reply_id=reply_id)
    # 普通消息：content 就是文本，reply_id 原样带上
    return MessageBody(content=content, reply_id=reply_id)

# 从数据库读出来的时间，按东八区理解，再转成东八区文本，给前端用
def format_wire_time(value: datetime) -> str:
    # 没有时区的按东八区理解；有时区的先转成东八区
    aware = value if value.tzinfo else value.replace(tzinfo=SHANGHAI)
    return aware.astimezone(SHANGHAI).strftime("%Y-%m-%d %H:%M:%S")

# 把一条 MySQL 行转成对外的消息响应
def row_to_cold_response(row: MessageModel) -> MessageResponse:
    message_type = MessageType(row.type)  # 数据库存的是 int，转成枚举
    return MessageResponse(
        session_id=row.session_id,  # 会话 ID
        sender_id=row.sender_id,  # 发送人 ID
        type=message_type,  # 消息类型（已转枚举）
        session_type=SessionType(row.session_type),  # 会话类型：int 转枚举
        created_time=format_wire_time(row.created_time),  # 时间转成 "年-月-日 时:分:秒"
        message_id=row.message_id,  # 消息 ID
        body=message_body_from_stored_content(  # content 还原成消息体
            message_type=message_type,
            content=row.content,
            reply_id=row.reply_id,
        ),
    )

# 消息仓储
class MessageRepository:
    def __init__(self, session: AsyncSession) -> None:  # 构造方法: 创建对象时把依赖存起来
        self.session = session

    # 幂等写入消息
    async def store(self, message: MessageRequest) -> bool:
        content = (
            json.dumps(message.body.to_wire(), ensure_ascii=False, separators=(",", ":"))
            if message.type is MessageType.RED_PACKET
            else message.body.content or ""
        )
        # 往 消息模型 插入一行
        statement = insert(MessageModel).values(
            message_id=message.message_id,
            sender_id=message.sender_id,
            session_id=message.session_id,
            type=message.type,
            content=content,
            reply_id=message.body.reply_id,
            session_type=message.session_type,
            created_time=parse_wire_time(message.created_time),
            updated_time=parse_wire_time(message.created_time),
        )
        statement = statement.on_duplicate_key_update(message_id=statement.inserted.message_id)
        result = cast(CursorResult[Any], await self.session.execute(statement))
        return result.rowcount >= 0

    # 按时间区间正向查询
    # after_ms: 起始时间
    # before_ms: 结束时间
    async def after(
            self,
            session_id: int,
            *,  # 星号后面的参数只能按名字传
            after_ms: int,
            before_ms: int,
    ) -> list[MessageModel]:
        return list(
            (
                await self.session.scalars(
                    select(MessageModel)
                    .where(  # 筛选条件
                        MessageModel.session_id == session_id,
                        MessageModel.created_time > epoch_ms_to_database(after_ms),
                        MessageModel.created_time < epoch_ms_to_database(before_ms),
                    )
                    # 按 消息模型的创建时间, 消息模型的消息ID 排序, 再取 创建时间
                    .order_by(MessageModel.created_time, MessageModel.message_id)
                )
            ).all()  # 全部取出来
        )
    # 按时间反向分页查询
    async def before(
        self,
        session_id: int,
        *,  # 星号后面的参数只能按名字传
        before_ms: int,
        limit: int,
    ) -> list[MessageModel]:
        rows: Sequence[MessageModel] = (  # 行(消息模型列表): 等查出一列结果全部取出来
            await self.session.scalars(
                select(MessageModel)
                .where(  # 筛选条件
                    MessageModel.session_id == session_id,
                    MessageModel.created_time < epoch_ms_to_database(before_ms),
                )
                # 按 消息模型的创建时间倒序, 消息模型的消息ID倒序 排序, 再取 创建时间
                .order_by(MessageModel.created_time.desc(), MessageModel.message_id.desc())
                .limit(limit)  # 最多取 上限 条
            )
        ).all()  # 全部取出来
        return list(rows)
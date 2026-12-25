"""Message table model; schema changes live in Alembic."""
# 离线数据服务的消息表模型：只描述 ORM 映射，真正的建表/改表交给 Alembic 迁移
# 这里对应的是“消息落库”用的那张 message 表，Kafka 的 STORE 消息最终会写进来

from datetime import datetime  # 时间类型：映射 DATETIME 字段

from sqlalchemy import BigInteger, DateTime, Index, Text, func, text  # 列类型、索引、SQL 函数/原生片段
from sqlalchemy.dialects.mysql import TINYINT  # MySQL 的 TINYINT：存类型、状态这种小整数更省空间

from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column  # ORM 基类、类型化字段声明

# 所有表共用的表选项：utf8mb4 字符集 + utf8mb4_0900_ai_ci 排序规则（支持中文和 emoji）
MYSQL_TABLE_OPTIONS = {"mysql_charset": "utf8mb4", "mysql_collate": "utf8mb4_0900_ai_ci"}

# ORM 基类：本服务所有表模型都继承它，Alembic 也靠它的元数据生成迁移
class Base(DeclarativeBase):
    pass  # 什么都不做，只占个位置

# 消息表：每一条聊天消息一行
class MessageModel(Base):
    __tablename__ = "message"  # 表名
    __table_args__ = (
        # 按会话查历史消息：先按会话过滤，再按时间排序，最常用的查询
        Index("ix_message_session_created", "session_id", "created_time"),
        # 按发送人查他发过的消息（比如个人主页、审计用）
        Index("ix_message_sender_created", "sender_id", "created_time"),
        # 按“引用的消息”反查：比如查某条消息被谁回复了
        Index("ix_message_reply_id", "reply_id"),
        MYSQL_TABLE_OPTIONS,  # 最后一项：表选项（字符集/排序规则，必须放最后）
    )
    # 消息ID：主键，雪花 ID，服务端生成，不靠数据库自增
    message_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    # 发送人ID：谁发的
    sender_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    # 会话ID：这条消息属于哪个聊天
    session_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    # 消息类型：文本、图片、红包等，用 TINYINT 存枚举值
    type: Mapped[int] = mapped_column(TINYINT, nullable=False)
    # 消息内容：文本形式（图片/文件一般存 URL 或 JSON），用 TEXT 能放长内容
    content: Mapped[str] = mapped_column(Text, nullable=False)
    # 回复的消息ID：引用回复时填，普通消息为空
    reply_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    # 会话类型：单聊 / 群聊，用 TINYINT 存
    session_type: Mapped[int] = mapped_column(TINYINT, nullable=False)
    # 创建时间：不传就由数据库填当前时间
    created_time: Mapped[datetime] = mapped_column(
        DateTime,
        nullable=False,
        server_default=func.current_timestamp(),
    )
    # 更新时间：插入时是当前时间，之后每次 UPDATE 由数据库自动刷新
    updated_time: Mapped[datetime] = mapped_column(
        DateTime,
        nullable=False,
        # 库默认值：当前时间；ON UPDATE 表示行一改就自动更新
        server_default=text("CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP"),
    )
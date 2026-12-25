"""Chat message frames shared with store-topic and push-topic."""

# 导入Self类型，用来给实例方法返回值标注自己
from typing import Self

# 基础契约模型，所有通信结构体都继承它
from xunzhou.contracts.base import ContractModel

# 消息类型枚举、会话类型枚举
from xunzhou.contracts.enums import MessageType, SessionType
# 线上传输用的时间戳类型
from xunzhou.contracts.types import WireTimestamp
# pydantic的模型校验装饰器，用来做自定义校验逻辑
from pydantic import model_validator


# 消息体，放消息里具体内容，文本、回复引用、红包信息都在这里
class MessageBody(ContractModel):
    content: str | None = None  # 消息文本内容，可以为空
    reply_id: int | None = None  # 要回复的那条消息id，回复消息时才填
    red_packet_id: str | None = None  # 红包id，发红包场景使用
    red_packet_wrapper_text: str | None = None  # 红包展示的提示文案


# 消息请求模型，客户端发往服务端的消息结构
class MessageRequest(ContractModel):
    session_id: int  # 会话id，标识属于哪个聊天会话
    receiver_id: int | None = None  # 接收人id，单聊必填、群聊不能填
    sender_id: int  # 发送人的用户id
    type: MessageType  # 消息类型：文本/红包/图片等
    session_type: SessionType  # 会话类型：单聊或者群聊
    created_time: WireTimestamp | None = None  # 消息创建时间，客户端可以带上
    message_id: int | None = None  # 服务端生成的消息id，发请求时一般不传
    body: MessageBody  # 消息具体内容，嵌套上面的MessageBody
    client_message_id: str | None = None  # 客户端本地生成的id，用来去重、确认送达

    # 模型构造完成之后执行校验
    @model_validator(mode="after")
    def receiver_matches_session_type(self) -> Self:
        # 如果是单聊，接收人id不能空
        if self.session_type is SessionType.DIRECT and self.receiver_id is None:
            raise ValueError("单聊消息必须指定接收者")
        # 如果是群聊，不能传接收人id
        if self.session_type is SessionType.GROUP and self.receiver_id is not None:
            raise ValueError("群聊消息不需要指定接收者")
        return self


# 消息响应模型，服务端推送给客户端的消息结构
class MessageResponse(ContractModel):
    session_id: int  # 会话id
    sender_id: int  # 发送人id
    type: MessageType  # 消息类型
    session_type: SessionType  # 会话类型：单聊/群聊
    created_time: WireTimestamp  # 消息创建时间，响应里一定有值
    message_id: int  # 服务端分配好的消息唯一id
    client_message_id: str | None = None  # 客户端原来的消息id，用来对应上本地消息
    nickname: str | None = None  # 发送者昵称，前端直接展示用
    avatar: str | None = None  # 发送者头像链接
    role: int | None = None  # 用户角色，比如群主、管理员
    body: MessageBody  # 嵌套消息内容
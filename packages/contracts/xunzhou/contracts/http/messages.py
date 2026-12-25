"""Offline and history request models."""

from xunzhou.contracts.base import ContractModel
from pydantic import Field

# 离线消息请求 (数据模型)
class OfflineMessageRequest(ContractModel):
    user_id: int  # 用户ID
    offline_time: int = Field(ge=0)

# 历史消息请求 (数据模型)
class HistoryMessageRequest(ContractModel):
    session_id: int  # 会话ID
    before_time: int = Field(ge=0)
    limit: int = Field(default=20, ge=1)
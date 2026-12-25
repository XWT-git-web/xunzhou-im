"""HTTP request and response contracts grouped by domain."""

from xunzhou.contracts.http.auth import (
    CodeLoginRequest,
    LoginSessionResponse,
    PasswordLoginRequest,
    TokenResponse,
    UpdateAvatarRequest,
    UploadUrlResponse,
    UserRegisterRequest,
)
from xunzhou.contracts.http.contact import (
    AddFriendRequest,
    ApplyCount,
    FriendApplication,
    FriendDetail,
    FriendSummary,
    ModifyApplicationRequest,
    NewSession,
)
from xunzhou.contracts.http.group import (
    CreateGroupRequest,
    CreateGroupResponse,
    GroupMemberMutationResponse,
    InviteGroupRequest,
)
from xunzhou.contracts.http.internal import (
    GroupMemberCount,
    GroupMembership,
    MessageValidation,
    SingleMessageValidateRequest,
    UserInfo,
    UserStatus,
)
from xunzhou.contracts.http.messages import (
    HistoryMessageRequest,
    OfflineMessageRequest,
)
from xunzhou.contracts.http.red_packet import (
    ReceiveResult,
    RedPacketBasic,
    RedPacketBody,
    RedPacketDetail,
    RedPacketReceiveRecord,
    RedPacketReceiveRequest,
    RedPacketSendRequest,
    RedPacketSendResponse,
)

__all__ = (
    "AddFriendRequest",
    "ApplyCount",
    "CodeLoginRequest",
    "CreateGroupRequest",
    "CreateGroupResponse",
    "FriendApplication",
    "FriendDetail",
    "FriendSummary",
    "GroupMemberCount",
    "GroupMemberMutationResponse",
    "GroupMembership",
    "HistoryMessageRequest",
    "InviteGroupRequest",
    "LoginSessionResponse",
    "MessageValidation",
    "ModifyApplicationRequest",
    "NewSession",
    "OfflineMessageRequest",
    "PasswordLoginRequest",
    "ReceiveResult",
    "RedPacketBasic",
    "RedPacketBody",
    "RedPacketDetail",
    "RedPacketReceiveRecord",
    "RedPacketReceiveRequest",
    "RedPacketSendRequest",
    "RedPacketSendResponse",
    "SingleMessageValidateRequest",
    "TokenResponse",
    "UpdateAvatarRequest",
    "UploadUrlResponse",
    "UserInfo",
    "UserRegisterRequest",
    "UserStatus",
)
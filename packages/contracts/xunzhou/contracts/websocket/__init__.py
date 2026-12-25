"""WebSocket chat and system-notification contracts."""

from xunzhou.contracts.websocket.messages import (
    MessageBody,
    MessageRequest,
    MessageResponse,
)

from xunzhou.contracts.websocket.notifications import (
    FriendApplicationNotification,
    FriendApplicationNotificationBody,
    NewGroupSessionNotification,
    NewGroupSessionNotificationBody,
    NewSessionNotification,
    NewSessionNotificationBody,
    SystemNotification,
    parse_system_notification,
)

PING = "ping"
PONG = "pong"
WEBSOCKET_PATH = "/ws/im"
MAX_FRAME_BYTES = 65_536

__all__ = (
    "MAX_FRAME_BYTES",
    "PING",
    "PONG",
    "WEBSOCKET_PATH",
    "FriendApplicationNotification",
    "FriendApplicationNotificationBody",
    "MessageBody",
    "MessageRequest",
    "MessageResponse",
    "NewGroupSessionNotification",
    "NewGroupSessionNotificationBody",
    "NewSessionNotification",
    "NewSessionNotificationBody",
    "SystemNotification",
    "parse_system_notification",
)
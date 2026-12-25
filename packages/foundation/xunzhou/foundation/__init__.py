"""Minimal runtime primitives shared by XunZhouIM services."""

from xunzhou.foundation.context import (
    RequestContext,
    bind_request_context,
    current_request_context,
)
from xunzhou.foundation.settings import ServiceSettings

__all__ = (
    "RequestContext",
    "ServiceSettings",
    "bind_request_context",
    "current_request_context",
)
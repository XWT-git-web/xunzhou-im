"""Service registration and discovery boundaries."""

from xunzhou.foundation.discovery.models import ServiceInstance

from xunzhou.foundation.discovery.nacos import NacosRegistry, create_nacos_registry

__all__ = ("NacosRegistry", "ServiceInstance", "create_nacos_registry")
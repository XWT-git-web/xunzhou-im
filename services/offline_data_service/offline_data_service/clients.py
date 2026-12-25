"""Caller-owned typed UserService client."""

import httpx  # HTTP 客户端
from xunzhou.contracts import ErrorCode  # 统一错误码：用户服务返回业务错误时使用
from xunzhou.foundation.discovery import NacosRegistry

from offline_data_service.service import OfflineError  # 离线业务异常，接口层会统一转成响应

# 服务发现 HTTP 客户端基类
class DiscoveredClient:
    # 构造方法: 创建对象时把依赖存起来
    def __init__(self, registry: NacosRegistry, http: httpx.AsyncClient) -> None:
        self._registry = registry
        self._http = http

    # 解析服务基址
    async def base_url(self, service_name: str, routing_key: str) -> str:
        instances = await self._registry.discover(service_name)
        instance = self._registry.choose_instance(instances, routing_key=routing_key)
        port = instance.metadata.get("httpPort", str(instance.port))
        if not port.isdigit():
            raise LookupError(f"{service_name} has invalid httpPort metadata")
        return f"http://{instance.ip}:{int(port)}"

# 用户服务客户端
class UserServiceClient(DiscoveredClient):
    # 获取用户会话 ID 列表
    async def session_ids(self, user_id: int, access_token: str) -> list[int]:
        base = await self.base_url("UserService", str(user_id))
        response = await self._http.get(
            f"{base}/api/user/get/sessions",
            params={"userId": user_id},
            headers={"Access-Token": access_token},
        )
        response.raise_for_status()  # 状态码不是 2xx 就报错
        payload = response.json()  # 成功时是裸数组；出错时是 {"code": ..., "message": ...}
        if isinstance(payload, dict):  # HTTP 200 但带错误壳子，说明用户服务返回了业务错误
            raise OfflineError(
                ErrorCode.SERVICE_UNAVAILABLE,
                str(payload.get("message") or "用户服务返回业务错误"),
            )
        return [int(value) for value in payload]
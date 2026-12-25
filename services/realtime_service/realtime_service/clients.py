"""Internal HTTP client from the realtime service to UserService."""

# 异步HTTP客户端，用来调别的服务
import httpx
# Nacos服务注册发现工具
from xunzhou.foundation.discovery import NacosRegistry
# 服务间鉴权：生成、解析服务token
from xunzhou.foundation.security import ServiceIdentity, ServiceTokenCodec


# Realtime服务调用下游的客户端封装
class RealtimeClients:
    def __init__(
        self,
        registry: NacosRegistry,       # Nacos注册发现实例
        http: httpx.AsyncClient,        # 复用的异步http客户端（连接池）
        service_tokens: ServiceTokenCodec, # 服务token生成器
    ) -> None:
        self._registry = registry
        self._http = http
        self._tokens = service_tokens

    # 内部方法：根据服务名 + 路由key，拿到目标服务的地址
    async def _base(self, service: str, routing_key: str) -> str:
        # 从Nacos查出这个服务所有可用实例
        instances = await self._registry.discover(service)
        # 根据routing_key做一致性哈希，选其中一个实例
        instance = self._registry.choose_instance(instances, routing_key=routing_key)
        # 优先读metadata里的httpPort，没有就用实例默认port
        port = instance.metadata.get("httpPort", str(instance.port))
        # 拼接成 http://ip:port
        return f"http://{instance.ip}:{int(port)}"

    # 内部方法：生成服务间调用请求头，带上服务身份token
    def _headers(self) -> dict[str, str]:
        # 给UserService证明：是RealTimeService在调用它
        return {"X-Service-Token": self._tokens.issue(ServiceIdentity("RealTimeService"))}

    # 关闭内部复用的 HTTP 客户端（由 API 进程持有连接池时调用）
    async def aclose(self) -> None:
        await self._http.aclose()

    # 校验单聊消息权限：双方是好友、没被拉黑、会话ID匹配
    async def validate_single(self, sender_id: int, receiver_id: int, session_id: int) -> bool:
        # 找UserService实例地址，用发送人做路由key，保证同一用户落到同一实例
        base = await self._base("UserService", str(sender_id))
        # 调用用户服务内部校验接口
        response = await self._http.post(
            f"{base}/api/internal/validation/single-message",
            json={
                "senderId": sender_id,  # 发送人
                "receiverId": receiver_id,  # 接收人
                "sessionId": session_id,  # 会话ID
            },
            headers=self._headers(),
        )
        # 网络层/网关层错误直接抛异常
        response.raise_for_status()
        payload = response.json()  # 统一响应壳子：{"code": 200, "data": {...}}
        if not isinstance(payload, dict) or payload.get("code") != 200:
            # 业务码不是 200：当成用户服务不可用，拒绝这条消息
            raise RuntimeError("UserService rejected single-message validation")
        data = payload.get("data") or {}
        return bool(data.get("allowed"))  # 只有明确 allowed=True 才放行

    # 校验群成员身份：不是群成员不允许往群里发消息
    async def is_member(self, user_id: int, session_id: int) -> bool:
        # 找UserService实例地址，按用户ID路由
        base = await self._base("UserService", str(user_id))
        response = await self._http.get(
            f"{base}/api/internal/group/isMember",
            params={"userId": user_id, "sessionId": session_id},
            headers=self._headers(),
        )
        response.raise_for_status()
        payload = response.json()  # 统一响应壳子
        if not isinstance(payload, dict) or payload.get("code") != 200:
            raise RuntimeError("UserService rejected group membership check")
        data = payload.get("data") or {}
        return bool(data.get("isMember"))  # 只有明确是成员才放行

    # 查询这个会话里面有哪些用户（接收人列表）
    async def members(self, session_id: int) -> list[int]:
        # 找UserService实例地址，用session_id做路由key
        base = await self._base("UserService", str(session_id))
        # GET请求，查会话接收者
        response = await self._http.get(
            f"{base}/api/user/get/receivers",
            params={"sessionId": session_id},
            headers=self._headers(),
        )
        # 如果返回4xx/5xx，直接抛异常
        response.raise_for_status()
        payload = response.json()
        if isinstance(payload, dict):  
            raise RuntimeError(str(payload.get("message") or "用户服务返回业务错误"))

        return [int(value) for value in payload]
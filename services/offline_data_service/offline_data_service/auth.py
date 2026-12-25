"""Access-token check for the offline API: verify the JWT, then Redis."""

import secrets  # 安全随机数
from dataclasses import dataclass

from xunzhou.contracts import ErrorCode

from xunzhou.foundation.security import JwtCodec, TokenType
from redis.asyncio import Redis

# 离线服务认证错误
# 离线服务认证错误 (自定义异常)
class OfflineAuthError(RuntimeError):
    def __init__(self, code: ErrorCode, message: str) -> None:  # 构造方法: 创建对象时把依赖存起来
        super().__init__(message)  # 把提示文字交给父类保存
        self.code = code
        self.message = message

# 认证上下文
@dataclass(frozen=True, slots=True)  # 数据类: 自动生成构造函数等方法, 不可修改, 省内存
# 认证上下文
class AuthContext:
    user_id: int  # 用户ID
    access_token: str  # 访问令牌

# 离线服务认证器
class OfflineAuthenticator:
    def __init__(self, codec: JwtCodec, redis: Redis) -> None:  # 构造方法: 创建对象时把依赖存起来
        self._codec = codec
        self._redis = redis

    # 认证令牌
    async def authenticate(self, token: str | None) -> AuthContext:
        if not token:
            # 未登录
            raise OfflineAuthError(ErrorCode.NOT_LOGIN_ERROR, "未登录")
        try:  # 下面这段可能出错, 出错交给 except 处理
            claims = self._codec.decode(token)
            if claims.token_type not in {None, TokenType.ACCESS}:
                raise ValueError("wrong token type")  # wrong token type
            user_id = int(claims.sub)
        except ValueError as error:
            # 令牌无效, 并带上原始异常
            raise OfflineAuthError(ErrorCode.TOKEN_INVALID, "令牌无效") from error
        current = await self._redis.get(f"access:token:{user_id}")
        if not secrets.compare_digest(token, str(current) if current else ""):
            # 未登录
            raise OfflineAuthError(ErrorCode.NOT_LOGIN_ERROR, "未登录")
        return AuthContext(user_id=user_id, access_token=token)
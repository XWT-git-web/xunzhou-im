"""长期存活的 HTTP 客户端：统一超时、链路追踪头和幂等重试，支持 async with 自动关闭。"""

import asyncio  # 异步编程：重试之间要等一下，不能死循环猛打下游
from dataclasses import dataclass
from typing import Any, Self, cast

import httpx  # 异步 HTTP 客户端，底层连接池、超时都靠它

from xunzhou.foundation.context import correlation_headers  # 从当前请求上下文里取链路追踪头

from xunzhou.foundation.settings import HttpClientSettings  # HTTP 客户端的配置项

# 这些方法天生幂等，失败了重试一次不会产生副作用，所以默认允许重试
_IDEMPOTENT_METHODS = frozenset({"DELETE", "GET", "HEAD", "OPTIONS", "PUT"})
# 这些状态码一般是临时性问题（超时、限流、网关抖动），值得再试一次
_RETRYABLE_STATUS = frozenset({408, 425, 429, 500, 502, 503, 504})
# 这些是连接/读写层面的临时异常，也可以重试；业务异常不在里面
_RETRYABLE_ERRORS = (
    httpx.ConnectError,
    httpx.ConnectTimeout,
    httpx.PoolTimeout,
    httpx.ReadError,
    httpx.ReadTimeout,
    httpx.RemoteProtocolError,
)

# HTTP 重试策略：试几次、每次失败后等多久
@dataclass(frozen=True, slots=True)  # 冻结的数据类：创建后不能改，slots 还能省点内存
class HttpRetryPolicy:
    attempts: int = 2  # 总共试几次（含第一次），默认 2
    backoff_seconds: float = 0.1  # 退避基数：第 n 次失败后等 backoff * n 秒

    def __post_init__(self) -> None:  # 构造完立刻校验，别让非法配置拖到运行时才炸
        if not 1 <= self.attempts <= 5:
            # 重试次数太少没意义，太多又容易把下游打垮，所以卡在 1~5
            raise ValueError("retry attempts must be between 1 and 5")
        if not 0 <= self.backoff_seconds <= 5:
            # 退避时间也不能太离谱，最多等 5 秒
            raise ValueError("retry backoff must be between 0 and 5 seconds")


# 对 httpx.AsyncClient 的薄封装：统一加超时、链路头、重试
class AsyncHttpClient:
    def __init__(  # 构造方法：把外部依赖存起来，方便测试时替换
        self,
        client: httpx.AsyncClient,
        *,
        retry_policy: HttpRetryPolicy | None = None,
        owns_client: bool = False,
    ) -> None:
        # client 由调用方传进来，测试时可以塞一个假的
        self._client = client
        # 没传重试策略就用默认的
        self._retry = retry_policy or HttpRetryPolicy()
        # 这个 client 是不是我们自己 new 出来的；是的话关闭时要负责回收
        self._owns_client = owns_client

    @classmethod
    def from_settings(
        cls,
        settings: HttpClientSettings,
        *,
        base_url: str = "",
    ) -> "AsyncHttpClient":
        # 把配置里的四个超时分别映射到 httpx：连接、读、写、从连接池拿连接
        timeout = httpx.Timeout(
            connect=settings.http_connect_timeout_seconds,
            read=settings.http_read_timeout_seconds,
            write=settings.http_write_timeout_seconds,
            pool=settings.http_pool_timeout_seconds,
        )
        # 连接池上限：总共最多开多少连接、其中多少保持长连接复用
        limits = httpx.Limits(
            max_connections=settings.http_max_connections,
            max_keepalive_connections=settings.http_max_keepalive_connections,
        )
        # 这里创建的 client 归我们自己管，关闭时要一起关掉
        return cls(
            httpx.AsyncClient(base_url=base_url, timeout=timeout, limits=limits),
            retry_policy=HttpRetryPolicy(
                attempts=settings.http_retry_attempts,
                backoff_seconds=settings.http_retry_backoff_seconds,
            ),
            owns_client=True,
        )

    async def request(
        self,
        method: str,
        url: str,
        *,
        retryable: bool | None = None,
        **kwargs: Any,
    ) -> httpx.Response:
        # 方法名统一转大写，后面判断幂等、发请求都用它
        normalized_method = method.upper()
        # 没显式指定能不能重试时：只有幂等方法才重试，避免 POST 重复下单
        may_retry = normalized_method in _IDEMPOTENT_METHODS if retryable is None else retryable
        # 复制一份调用方传进来的 headers，别直接改人家的字典
        headers = dict(kwargs.pop("headers", {}))
        # 把当前请求上下文里的链路追踪头补进去；调用方自己传了就不覆盖
        for key, value in correlation_headers().items():
            headers.setdefault(key, value)

        # 最多试 attempts 次，attempt 从 1 开始，退避也按它算
        for attempt in range(1, self._retry.attempts + 1):
            try:  # 下面这段可能出错，出错交给 except 处理
                response = await self._client.request(
                    normalized_method,
                    url,
                    headers=headers,
                    **kwargs,
                )
            except _RETRYABLE_ERRORS:
                # 不能重试，或者已经是最后一次了：把异常原样抛给调用方
                if not may_retry or attempt == self._retry.attempts:
                    raise
            else:  # 没有抛异常才走这里
                # 状态码正常、不允许重试、或已经是最后一次，就直接把响应返回
                if (
                    not may_retry
                    or response.status_code not in _RETRYABLE_STATUS
                    or attempt == self._retry.attempts
                ):
                    return response
                # 状态码可重试但还没到最后一次：先关掉这个响应，免得连接泄漏
                await response.aclose()
            # 走到这里说明还要再试：按 attempt 做线性退避，等一会儿再打
            await asyncio.sleep(self._retry.backoff_seconds * attempt)
        # 理论上循环里一定会 return 或 raise，这里只是兜底，防止意外退出
        raise RuntimeError("HTTP retry loop exhausted without result")

    async def request_json(self, method: str, url: str, **kwargs: Any) -> object:
        # 先走统一的重试和超时逻辑
        response = await self.request(method, url, **kwargs)
        # 4xx/5xx 直接抛 HTTPStatusError，让调用方知道请求失败
        response.raise_for_status()
        # 这里不假设具体结构，返回 object，调用方自己用契约模型去解析
        return cast(object, response.json())

    async def aclose(self) -> None:
        # 只有自己创建的 client 才负责关闭；外面传进来的由外面管
        if self._owns_client:
            await self._client.aclose()

    async def __aenter__(self) -> Self:
        # 支持 async with AsyncHttpClient(...) as client:
        return self

    async def __aexit__(self, *_exc_info: object) -> None:
        # 退出 async with 时自动关闭，正常退出和异常都会走到这里
        await self.aclose()

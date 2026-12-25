"""Cold/hot message merge and authorization use cases."""
# 离线查询业务用例层：融合 Redis 热缓存与 MySQL 冷存储，并校验用户会话成员权限

from dataclasses import dataclass  # 数据类：自动生成构造方法
from typing import Protocol  # 协议：只定义“方法长什么样”，不绑实现，方便替换和测试

from xunzhou.contracts import ErrorCode  # 统一错误码
from xunzhou.contracts.http import (  # HTTP 请求模型
    HistoryMessageRequest,  # 历史消息请求
    OfflineMessageRequest,  # 离线消息请求
)
from xunzhou.contracts.websocket import MessageResponse  # 返回给前端的消息结构

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker  # 异步会话 / 会话工厂

from offline_data_service.integrations.redis import HotMessageStore  # Redis 热消息仓库
from offline_data_service.storage.repository import (  # MySQL 仓储和转换工具
    MessageRepository,  # 冷数据查询
    datetime_to_epoch_ms,  # datetime → 毫秒时间戳
    row_to_cold_response,  # 数据库行 → MessageResponse
)

# 离线查询的业务异常：带错误码，接口层直接转成统一响应
class OfflineError(RuntimeError):
    def __init__(self, code: ErrorCode, message: str) -> None:
        super().__init__(message)  # 提示文案交给父类保存，str(exc) 能拿到
        self.code = code  # 错误码：上层用它决定返回给前端的 code
        self.message = message  # 提示文案：给用户看的那句话

# 用户服务客户端协议：离线服务需要它来判断“这个人能不能看这个会话”
class UserClient(Protocol):
    # 查这个用户加入了哪些会话；查不到就没权限
    async def session_ids(self, user_id: int, access_token: str) -> list[int]: ...

# 带时间戳的消息：冷热数据合并时，用时间戳排序和去重
@dataclass(frozen=True, slots=True)  # 不可变、省内存；只用来装数据
class TimedMessage:
    timestamp_ms: int  # 消息时间（毫秒），排序/比较用
    message: MessageResponse  # 消息本身，最终返回给前端

# 消息查询服务：离线消息、历史消息都走它
class MessageQueryService:
    # 构造方法：把数据库、Redis、用户客户端都存起来
    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],  # 查 MySQL 用
        hot_store: HotMessageStore,  # 查 Redis 热数据用
        user_client: UserClient,  # 查“这个用户有哪些会话”用
        hot_retention_days: int = 7,  # 热数据保留天数，默认 7 天
    ) -> None:
        self._sessions = session_factory
        self._hot = hot_store
        self._users = user_client
        # 把“天”换算成毫秒，后面用来算热/冷的分界线
        self._retention_ms = hot_retention_days * 24 * 60 * 60 * 1000

    # 拉取离线消息：用户离线期间，每个会话错过了哪些消息
    # 返回 {会话ID字符串: 消息列表}，没有新消息的会话不会出现在结果里
    async def offline(
        self,
        request: OfflineMessageRequest,  # 请求：哪个用户、从哪个时间点开始补
        *,
        authenticated_user_id: int,  # 从 token 解析出来的用户
        access_token: str,  # 原始 token，调用户服务时透传
        now_ms: int,  # 当前时间（毫秒），由调用方传入，方便测试
    ) -> dict[str, list[MessageResponse]]:
        # 防止查别人的消息：请求里的 user_id 必须和登录用户一致
        if request.user_id != authenticated_user_id:
            raise OfflineError(ErrorCode.TOKEN_MISMATCH, "令牌与用户不匹配")
        # 先问用户服务：这个人加入了哪些会话
        session_ids = await self._users.session_ids(authenticated_user_id, access_token)
        # 热/冷分界线：比“现在 - 保留天数”更早的消息，只能去 MySQL 查
        boundary = now_ms - self._retention_ms
        result: dict[str, list[MessageResponse]] = {}
        # 一个会话一个会话地补；没有新消息就跳过，不返回空列表
        for session_id in session_ids:
            messages = await self._after(session_id, request.offline_time, boundary)
            if messages:
                # 只把消息本身放进结果，时间戳用来排序，不用返回
                result[str(session_id)] = [item.message for item in messages]
        return result
    # 拉取历史消息：从 before_time 往前翻，最多 limit 条，返回“新 → 旧”
    async def history(
        self,
        request: HistoryMessageRequest,  # 请求：哪个会话、从哪之前翻、要几条
        *,
        authenticated_user_id: int,  # 当前登录用户
        access_token: str,  # 原始 token，查成员资格时带上
        now_ms: int,  # 当前时间（毫秒），用来算热/冷边界
    ) -> list[MessageResponse]:
        # 先确认“这个人是不是这个会话的成员”，不是就直接拒绝
        await self._require_membership(request.session_id, authenticated_user_id, access_token)
        # 热/冷分界线：比“现在 - 保留天数”更早的消息，Redis 里没有
        boundary = now_ms - self._retention_ms
        timed: list[TimedMessage] = []

        # 只有请求的时间还在热窗口内，才去 Redis 查；
        # 如果 before_time 已经早于 boundary，Redis 里肯定没有，直接跳过
        if request.before_time > boundary:
            timed.extend(
                TimedMessage(score, message)
                # Redis 的 before 就是“取 before_time 之前、最近的 limit 条”，倒序
                for score, message in await self._hot.before(
                    request.session_id,
                    request.before_time,
                    request.limit,
                )
            )

        # Redis 没凑够 limit 条（比如热数据缺失/被清空），剩下的从 MySQL 补
        if len(timed) < request.limit:
            remaining = request.limit - len(timed)  # 还差几条
            # Redis 可能滞后（Canal 还没补写），所以即使热数据有结果，也要看看库里有没有
            async with self._sessions() as session:
                rows = await MessageRepository(session).before(
                    request.session_id,
                    before_ms=request.before_time,
                    limit=remaining,  # 只补差额，避免多查
                )
            timed.extend(
                TimedMessage(datetime_to_epoch_ms(row.created_time), row_to_cold_response(row))
                for row in rows
            )
        # 两边结果可能重叠：按 message_id 去重，再按时间倒序（新 → 旧），最后截到 limit
        return [item.message for item in self._deduplicate(timed, reverse=True)[: request.limit]]

    # 合并热（Redis）和冷（MySQL）两边，拿到 after_ms 之后的消息
    # boundary_ms 是热/冷分界线：比它早的，Redis 里没有，只能查 MySQL
    async def _after(
        self,
        session_id: int,  # 哪个会话
        after_ms: int,  # 从哪个时间点之后开始补（毫秒）
        boundary_ms: int,  # 热数据最早能追溯到的时间（now - 保留天数）
    ) -> list[TimedMessage]:
        timed: list[TimedMessage] = []  # 先收着，最后统一去重排序

        # 第一段：Redis 热数据。
        # Redis 只有最近 7 天，所以起点取 max(after_ms, boundary_ms)：
        # 请求更早也没用，Redis 里没有；请求更晚就按请求的来。
        hot_after = after_ms if after_ms >= boundary_ms else boundary_ms
        timed.extend(
            TimedMessage(score, message)
            for score, message in await self._hot.after(session_id, hot_after)
        )

        # 第二段和第三段走 MySQL：
        #   1) 如果请求的时间早于热数据边界，先把“更早的那一段”从 MySQL 补上；
        #   2) 再把“最近的一段”也从 MySQL 查一遍，兜底 Redis 可能漏写/被清空的情况。
        async with self._sessions() as session:
            if after_ms < boundary_ms:
                # 查 [after_ms, boundary_ms) 这段“冷数据”
                rows = await MessageRepository(session).after(
                    session_id,
                    after_ms=after_ms,
                    before_ms=boundary_ms,
                )
                timed.extend(
                    TimedMessage(datetime_to_epoch_ms(row.created_time), row_to_cold_response(row))
                    for row in rows
                )
            # 最近一段：从 max(after_ms, boundary_ms - 1) 一直到最新
            # 用 boundary_ms - 1 是因为仓储查询是“严格大于”，减 1 才能把边界那一毫秒也包含进来
            recent_rows = await MessageRepository(session).after(
                session_id,
                after_ms=max(after_ms, boundary_ms - 1),
                before_ms=2**63 - 1,  # 等价于“不设上限”
            )
            timed.extend(
                TimedMessage(datetime_to_epoch_ms(row.created_time), row_to_cold_response(row))
                for row in recent_rows
            )
        # 热数据和冷数据可能有重叠（同一条消息两边都有），按 message_id 去重后按时间正序排
        return self._deduplicate(timed, reverse=False)

    # 校验“这个人是不是这个会话的成员”，不是就拒绝
    async def _require_membership(
        self,
        session_id: int,  # 要访问的会话
        user_id: int,  # 当前用户
        access_token: str,  # 原始 token，调用户服务时带上
    ) -> None:
        if session_id not in await self._users.session_ids(user_id, access_token):
            raise OfflineError(ErrorCode.NO_AUTH_ERROR, "无权访问该会话")

    # 去重 + 排序：同一条消息（message_id 相同）只保留一条
    @staticmethod
    def _deduplicate(items: list[TimedMessage], *, reverse: bool) -> list[TimedMessage]:
        # 用字典按 message_id 收：后出现的会覆盖先出现的，天然去重
        by_id = {item.message.message_id: item for item in items}
        # 按“时间 + message_id”排序，同一毫秒的消息顺序也稳定
        # reverse=False 是旧→新（离线补消息用）；reverse=True 是新→旧（翻历史用）
        return sorted(
            by_id.values(),
            key=lambda item: (item.timestamp_ms, item.message.message_id),
            reverse=reverse,
        )

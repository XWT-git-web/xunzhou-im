"""Redis DB2 hot-message ZSET adapter."""
# 这个文件只干一件事：把“最近几天的消息”存进 Redis 的有序集合（zset），方便按时间查
# 每个会话一个 zset：成员是整条消息的 JSON，分数是消息时间（毫秒）
# 为什么用 zset 而不是 list：既能按时间排序，又能按时间范围取，list 做不到

from typing import cast  # cast 只给类型检查器看，运行时不会真的转换任何东西

from xunzhou.contracts.websocket import MessageResponse  # 消息统一模型：存进去、取出来都靠它
from redis.asyncio import Redis  # 异步 Redis 客户端

# 热消息仓库：负责写入、增量拉取、历史翻页、探活、关闭
class HotMessageStore:
    # 构造方法：把 Redis 客户端和保留时长存到对象里
    def __init__(self, client: Redis, *, retention_ms: int) -> None:
        self._client = client  # 真正执行 Redis 命令的客户端
        self._retention_ms = retention_ms  # 消息最多保留多久（毫秒），超出的会被裁掉

    # 类方法：不用外部先建客户端，直接从连接串造一个 HotMessageStore
    @classmethod  # 类方法：第一个参数是类本身（cls），不是实例
    def from_url(cls, url: str, *, database: int, retention_days: int) -> "HotMessageStore":
        return cls(  # 调用自己的构造方法，把下面两样东西传进去
            Redis.from_url(  # 根据 URL 创建异步 Redis 客户端
                url,  # 连接串，比如 redis://127.0.0.1:6379/0
                db=database,  # 用第几个库，离线服务固定用 DB2
                decode_responses=True,  # 读出来的字节自动解码成字符串
                protocol=2,  # 固定 RESP2 协议，兼容性最好
            ),
            # 保留天数换算成毫秒：天 → 24 小时 → 60 分 → 60 秒 → 1000 毫秒
            retention_ms=retention_days * 24 * 60 * 60 * 1000,
        )

    # 探活：能 ping 通就说明 Redis 正常
    async def ping(self) -> bool:
        # ping 成功返回 True/PONG，这里统一转成 bool，返回值更明确
        return bool(await self._client.ping())

    # 写入一条热消息，同时把过期的旧消息裁掉
    async def put(self, message: MessageResponse, *, score_ms: int, now_ms: int) -> None:
        key = self.key(message.session_id)  # 先算出这个会话对应的 zset 名字
        member = message.model_dump_json(  # 把整条消息序列化成 JSON 字符串
            by_alias=True,  # 字段名用对外的别名（驼峰），和前端字段保持一致
            exclude_none=False,  # 值为 None 的字段也保留，保证结构稳定
        )
        # 开一个事务管道：两条命令要么都执行，要么都不执行
        async with self._client.pipeline(transaction=True) as pipeline:
            # ZADD：把消息按 score（毫秒时间）放进 zset；member 相同会覆盖分数，天然去重
            pipeline.zadd(key, {member: score_ms})
            # ZREMRANGEBYSCORE：删掉分数在 [0, 当前时间 - 保留时长] 之间的旧成员
            pipeline.zremrangebyscore(
                key,  # 还是这个会话的 zset
                0,  # 最小分数：从 0 开始
                now_ms - self._retention_ms,  # 最大分数：早于“现在减保留时长”的都算过期
            )
            # 真正提交：前面只是把命令攒在管道里，这里才一起发给 Redis
            await pipeline.execute()

    # 增量拉取：拿“某个时间点之后”的消息，按时间正序（旧 → 新）
    async def after(self, session_id: int, after_ms: int) -> list[tuple[int, MessageResponse]]:
        values = cast(  # 告诉类型检查器：下面返回的就是这个结构
            list[tuple[str, float]],  # 每个元素是 (member 字符串, score 浮点数)
            await self._client.zrangebyscore(  # ZRANGEBYSCORE：按分数范围正序取
                self.key(session_id),  # 会话对应的 zset
                after_ms + 1,  # 最小分数：游标 +1，跳过游标那条本身，避免重复
                "+inf",  # 最大分数：正无穷，一直取到最新
                withscores=True,  # 连分数一起返回，后面要转成时间
            ),
        )
        return [  # 把 Redis 的结果转成业务要的格式
            # 每个元素：分数转 int 当时间戳，member 反序列化成消息对象
            (int(score), MessageResponse.model_validate_json(payload))
            for payload, score in values  # 注意 Redis 给的是 (member, score) 这个顺序
        ]

    # 历史翻页：拿“某个时间点之前”的 limit 条，按时间倒序（新 → 旧）
    async def before(
        self,
        session_id: int,  # 哪个会话
        before_ms: int,  # 游标：只看比这个时间更早的消息
        limit: int,  # 最多取多少条
    ) -> list[tuple[int, MessageResponse]]:
        values = cast(  # 同样只是给类型检查器看的
            list[tuple[str, float]],  # 每个元素是 (member 字符串, score 浮点数)
            await self._client.zrevrangebyscore(  # ZREVRANGEBYSCORE：按分数倒序取
                self.key(session_id),  # 会话对应的 zset
                before_ms - 1,  # 最大分数：游标 -1，跳过游标那条，避免翻页重复
                0,  # 最小分数：取到 0 为止
                start=0,  # 从倒序结果的第 0 条开始
                num=limit,  # 最多取 limit 条
                withscores=True,  # 连分数一起返回
            ),
        )
        return [  # 转成业务格式
            # (时间毫秒, 消息对象)；注意顺序是倒序，第一条是最新的
            (int(score), MessageResponse.model_validate_json(payload))
            for payload, score in values  # Redis 返回顺序是 (member, score)
        ]

    # zset 的键名：一个会话一个，所有服务实例共享同一份热数据
    @staticmethod  # 静态方法：不需要 self，也不需要 cls
    def key(session_id: int) -> str:
        # 用 f-string 拼出 "session:123" 这种名字
        return f"session:{session_id}"

    # 关闭连接：服务退出时调用，释放 Redis 连接池
    async def aclose(self) -> None:
        # aclose 是 redis-py 的异步关闭方法
        await self._client.aclose()
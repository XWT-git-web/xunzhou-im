"""Redis amount pool, claim scripts and expiry queue."""
# 红包金额池的 Redis 操作：预先把每份金额放进列表，抢的时候原子弹出一份
# 文件里放的是 Lua 脚本，脚本在 Redis 里整段执行，中间不会被别的请求插队

from dataclasses import dataclass  # 数据类：用来定义轻量的数据载体

from redis.asyncio import Redis  # 异步 Redis 客户端

# 原子领取脚本：防重复、从金额池弹出一份、记录谁领了多少
# KEYS[1] = 金额池列表，KEYS[2] = 领取记录哈希（userId -> 金额）
# ARGV[1] = 用户ID，ARGV[2] = 记录过期时间（秒）
# 返回：{-1, 上次金额} 表示重复领取；{-2, 0} 表示已抢完；{金额, 是否刚领完} 表示成功
RECEIVE_SCRIPT = """
local poolKey = KEYS[1]
local recordsKey = KEYS[2]
local userId = ARGV[1]
local ttl = tonumber(ARGV[2])
if redis.call('HEXISTS', recordsKey, userId) == 1 then
    return {-1, tonumber(redis.call('HGET', recordsKey, userId))}
end
local amount = redis.call('LPOP', poolKey)
if not amount then
    return {-2, 0}
end
redis.call('HSET', recordsKey, userId, amount)
redis.call('EXPIRE', recordsKey, ttl)
local completed = 0
if redis.call('LLEN', poolKey) == 0 then completed = 1 end
return {tonumber(amount), completed}
"""

# 初始化金额池脚本：把事先算好的每份金额塞进列表，已存在就跳过（可重复调用）
# KEYS[1] = 金额池；ARGV 前面全是金额，最后一个参数是过期时间（秒）
# 返回实际写入的份数；池子已存在时返回 0
INIT_SCRIPT = """
local poolKey = KEYS[1]
if redis.call('EXISTS', poolKey) == 1 then return 0 end
for index = 1, #ARGV - 1 do redis.call('RPUSH', poolKey, ARGV[index]) end
redis.call('EXPIRE', poolKey, tonumber(ARGV[#ARGV]))
return #ARGV - 1
"""

# 认领到期红包的脚本：把“到期队列”里到点的红包挪到“处理中队列”，并打上租约
# KEYS[1] = 到期队列（zset：member=红包ID，score=到期时间，单位毫秒）
# KEYS[2] = 处理中队列（zset：member=红包ID，score=租约截止时间，单位毫秒）
# ARGV[1] = 当前时间毫秒，score <= 它的才算“到点”
# ARGV[2] = 租约截止时间毫秒，通常是 当前时间 + lease_ms
# ARGV[3] = 本次最多领多少个
#
# 关于 ZRANGEBYSCORE 的参数，按位置拆开看：
#   ZRANGEBYSCORE 集合名 最小分数 最大分数 [LIMIT 跳过几个 取几个]
#   - 集合名：inflightKey 或 dueKey；
#   - '-inf'：负无穷，表示不设下限；
#   - nowMs：上限，且包含等于（score <= nowMs 都算）；
#   - 'LIMIT', 0, limit：从第 0 个开始（不跳过），最多取 limit 个。
#   所以第一句的意思是：从处理中队列里找出 score <= nowMs 的成员，
#   也就是“租约已经过期”的红包，按 score 从小到大排（过期越久越靠前），最多取 limit 个。
#   第二句同理：从到期队列里找 score <= nowMs 的成员，也就是“已经到点”的红包。
#
# 执行分两段：
#   1. 先“捡尸”：处理中队列里租约已经过期的，说明上一个处理者可能挂了，
#      把它们移回到期队列，score 设成当前时间，让它们马上可以重新被领；
#   2. 再从到期队列领走 score <= 当前时间的红包，移进处理中队列，
#      score 设成租约截止时间，告诉别人“这个我正在处理，先别碰”。
# 注意：第 1 步移回的红包 score 就是当前时间，所以第 2 步同一次调用里会把它们一起领走（受 limit 限制）。
# 返回本次真正领到的红包ID列表。
CLAIM_DUE_SCRIPT = """
local dueKey = KEYS[1]
local inflightKey = KEYS[2]
local nowMs = tonumber(ARGV[1])
local leaseUntil = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local stale = redis.call('ZRANGEBYSCORE', inflightKey, '-inf', nowMs, 'LIMIT', 0, limit)
for _, member in ipairs(stale) do
    redis.call('ZREM', inflightKey, member)
    redis.call('ZADD', dueKey, nowMs, member)
end
local due = redis.call('ZRANGEBYSCORE', dueKey, '-inf', nowMs, 'LIMIT', 0, limit)
for _, member in ipairs(due) do
    redis.call('ZREM', dueKey, member)
    redis.call('ZADD', inflightKey, leaseUntil, member)
end
return due
"""


# Redis 领取脚本的返回结果：把 Lua 返回的数组翻译成一个好用的对象
@dataclass(frozen=True, slots=True)  # 数据类：自动生成构造方法；frozen 创建后不能改，slots 省内存
class ClaimResult:
    code: int  # 状态码：0 领取成功，-1 之前已经领过，-2 红包已被抢完
    amount: int | None = None  # 领到的金额（分）；-2 时没有金额，所以可空
    completed: bool = False  # 这次领取是不是刚好把最后一份领走

# 红包在 Redis 里的读写入口：金额池、领取记录、到期队列都从这里操作
class RedPacketRedis:
    DUE_KEY = "redpacket-expire-zset"  # 到期队列的键：有序集合（zset），存该处理过期的红包
    INFLIGHT_KEY = "redpacket-expire-inflight-zset"  # 处理中队列的键：已从到期队列捞走、还没处理完的红包放这里

    # 构造方法: 创建对象时把依赖存起来
    def __init__(self, redis: Redis, *, ttl_seconds: int) -> None:
        self.redis = redis  # Redis 客户端，后面所有操作都靠它
        self.ttl_seconds = ttl_seconds  # 过期时间（秒）：金额池和领取记录都按这个时间过期

    @staticmethod  # 静态方法: 不需要 self，用类名就能调
    def pool_key(red_packet_id: int) -> str:
        # 金额池的键：一个红包一个列表，键里带红包ID避免互相串
        return f"redpacket:{red_packet_id}:pool"

    @staticmethod  # 静态方法: 不需要 self，用类名就能调
    def records_key(red_packet_id: int) -> str:
        # 领取记录的键：一个红包一个哈希，字段是 userId、值是领到的金额
        return f"redpacket:{red_packet_id}:records"

    # 写入金额池：把预先算好的每份金额一次性塞进 Redis
    async def initialize(self, red_packet_id: int, amounts: list[int]) -> bool:
        result = await self.redis.eval(
            INIT_SCRIPT,
            1,  # 这个脚本只用到 1 个 KEYS
            self.pool_key(red_packet_id),
            *(str(amount) for amount in amounts),  # 金额转字符串后逐个摊开传；Redis 参数只能是字符串
            str(self.ttl_seconds),  # 最后一个参数是过期时间，Lua 靠位置区分金额和 TTL
        )
        # 脚本返回实际写入的份数；等于金额总数才算全部写成功
        # 注意：池子已存在时脚本直接返回 0，这里也会得到 False
        return int(result) == len(amounts)

    # 用户抢一份红包：查重、弹金额、写记录全在 Lua 里一条龙完成
    async def claim(self, red_packet_id: int, user_id: int) -> ClaimResult:
        raw = await self.redis.eval(
            RECEIVE_SCRIPT,
            2,  # 这个脚本用到 2 个 KEYS：金额池 + 领取记录
            self.pool_key(red_packet_id),
            self.records_key(red_packet_id),
            str(user_id),
            str(self.ttl_seconds),
        )
        values = [int(value) for value in raw]  # Lua 返回的一串值，先统一转成整数
        if values[0] == -1:
            # -1：之前领过，第二个值是上次领到的金额
            return ClaimResult(-1, values[1])
        if values[0] == -2:
            # -2：池子空了，已经被抢完
            return ClaimResult(-2)
        # 0：领取成功，第二个值是金额，第三个值表示是不是刚好领完
        return ClaimResult(0, values[0], bool(values[1]))

    # 登记到期时间：把红包ID放进“到期队列”
    # score 是到期时间戳（毫秒），扫描器按 score 找“已经到点”的红包
    async def register_expiry(self, red_packet_id: int, expires_at_ms: int) -> None:
        await self.redis.zadd(self.DUE_KEY, {str(red_packet_id): expires_at_ms})

    # 领一批到期的红包去处理：Lua 里保证“从到期队列挪到处理中队列”是原子的
    # 返回这轮要处理的红包ID；这些ID同时已经被打上 lease_ms 的租约
    async def claim_due(self, *, now_ms: int, lease_ms: int, limit: int) -> list[int]:
        # 脚本还会顺手“捡尸”：处理中队列里租约已过期的，说明之前的处理者可能挂了，
        # 会把它们移回到期队列，跟正常到期的红包一起重新领出来
        raw = await self.redis.eval(
            CLAIM_DUE_SCRIPT,
            2,  # 脚本用到 2 个 KEYS：到期队列 + 处理中队列
            self.DUE_KEY,
            self.INFLIGHT_KEY,
            str(now_ms),  # 当前时间：score <= 它的才算到期
            str(now_ms + lease_ms),  # 租约截止时间：处理中队列里用这个当 score
            str(limit),  # 一次最多领多少个
        )
        return [int(value) for value in raw]  # Redis 返回字符串，转成 int 方便业务用

    # 确认处理完成：从处理中队列彻底摘掉，之后不会再被扫到
    async def acknowledge_expiry(self, red_packet_id: int) -> None:
        await self.redis.zrem(self.INFLIGHT_KEY, str(red_packet_id))

    # 处理失败/需要延后：把红包从处理中队列退回，重新排到期时间
    # score_ms 传新的“到期时间”，比如现在 + 重试间隔
    async def requeue_expiry(self, red_packet_id: int, *, score_ms: int) -> None:
        # 用事务管道打包两条命令，避免“删了但没加回去”的中间状态
        async with self.redis.pipeline(transaction=True) as pipe:
            pipe.zrem(self.INFLIGHT_KEY, str(red_packet_id))  # 先从处理中队列移除
            pipe.zadd(self.DUE_KEY, {str(red_packet_id): score_ms})  # 再按新的时间放回到期队列
            await pipe.execute()  # 一次性提交


    # 读取这个红包的全部领取记录：userId -> 金额
    async def records(self, red_packet_id: int) -> dict[int, int]:
        raw = await self.redis.hgetall(self.records_key(red_packet_id))
        # hgetall 返回的键值都是字节串，统一转成 int 方便业务直接用
        return {int(user_id): int(amount) for user_id, amount in raw.items()}

    # 查某个用户在这个红包里领过多少钱；没领过返回 None
    async def previous_amount(self, red_packet_id: int, user_id: int) -> int | None:
        value = await self.redis.hget(self.records_key(red_packet_id), str(user_id))
        return int(value) if value is not None else None

    # 清理：金额池、领取记录、到期队列里的痕迹一次删干净
    async def cleanup(self, red_packet_id: int) -> None:
        # 开事务管道：几条命令攒在一起提交，减少来回网络开销，中间不会被别的命令插队
        async with self.redis.pipeline(transaction=True) as pipe:
            # 删掉金额池和领取记录这两个键
            pipe.delete(self.pool_key(red_packet_id), self.records_key(red_packet_id))
            # 把红包从到期队列里摘掉，省得后面再被扫到
            pipe.zrem(self.DUE_KEY, str(red_packet_id))
            # 也从处理中队列里摘掉
            pipe.zrem(self.INFLIGHT_KEY, str(red_packet_id))
            # 真正提交：前面只是把命令攒在管道里，这里才发出去
            await pipe.execute()
"""Process-level resources of the offline data service."""
# 离线服务的“进程级资源”：数据库引擎/会话、Redis 客户端、热消息仓库
# 一个服务进程启动时建一份，所有 worker/handler 共用；退出时统一关掉
# 统一收在这里的好处：连接池不会被到处 new，关闭顺序也有地方管

from dataclasses import dataclass  # 数据类：自动生成构造方法，省得手写 __init__

from redis.asyncio import Redis  # 异步 Redis 客户端

from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker  # 引擎 / 会话 / 会话工厂类型

from offline_data_service.config import OfflineSettings  # 配置：连接串、库号、保留天数都从这里来

from offline_data_service.integrations.mysql import create_engine, session_factory  # 建 MySQL 引擎和会话工厂

from offline_data_service.integrations.redis import HotMessageStore  # 热消息仓库：zset 的读写封装

# 运行时核心：把进程里要用的资源打包成一个对象，用完一起关
@dataclass(slots=True)  # slots：字段固定，省内存，也不容易手滑加错属性
class OfflineCore:
    engine: AsyncEngine  # 数据库引擎：底层连接池就在它里面
    sessions: async_sessionmaker[AsyncSession]  # 会话工厂：每次调用产出一个新会话
    redis: Redis  # 普通 Redis 客户端：health 检查、通用命令用
    hot: HotMessageStore  # 热消息仓库：内部自己持有一个 Redis 客户端

    # 关闭所有资源：服务退出时调用
    async def close(self) -> None:
        await self.hot.aclose()  # 先关热消息仓库里的 Redis 客户端
        await self.redis.aclose()  # 再关普通 Redis 客户端
        await self.engine.dispose()  # 最后关数据库连接池

# 按配置构建运行时核心：一个进程只建一次
def build_core(settings: OfflineSettings) -> OfflineCore:
    # 先建数据库引擎，后面会话工厂要基于它
    engine = create_engine(settings.mysql_dsn)
    return OfflineCore(
        engine=engine,  # 引擎原样放进去，方便关闭时 dispose
        sessions=session_factory(engine),  # 用同一个引擎造会话工厂
        redis=Redis.from_url(  # 通用 Redis 客户端
            settings.redis_url,  # Redis 地址
            db=settings.redis_db,  # 用配置里的库号（离线服务默认 DB2）
            decode_responses=True,  # 读出来直接是字符串
            protocol=2,  # RESP2，兼容性最好
        ),
        # 注意：HotMessageStore.from_url 内部会再建一个 Redis 客户端
        # 所以这里实际有两个到同一个库的连接池
        hot=HotMessageStore.from_url(
            settings.redis_url,  # 同样的 Redis 地址
            database=settings.redis_db,  # 同样的库号
            retention_days=settings.hot_retention_days,  # 热消息保留天数，默认 7 天
        ),
    )
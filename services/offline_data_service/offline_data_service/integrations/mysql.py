"""MySQL engine and session factory for the offline data service."""
# 离线数据服务的数据库入口：负责建 MySQL 异步引擎和会话工厂
# 别的地方要连库，都从这里拿 engine / session 工厂，不自己 new

from sqlalchemy.ext.asyncio import (  # SQLAlchemy 异步相关类型和函数
    AsyncEngine,  # 异步引擎类型
    AsyncSession,  # 异步会话类型
    async_sessionmaker,  # 会话工厂：每次调用生成一个新会话
    create_async_engine,  # 创建异步引擎
)

# 创建 MySQL 异步引擎：先检查驱动，再配连接池
def create_engine(dsn: str) -> AsyncEngine:
    # 只认 asyncmy 异步驱动；写成 pymysql/mysqlclient 这类同步驱动，后面 await 会直接炸
    if not dsn.startswith("mysql+asyncmy://"):
        # 提前报清楚，而不是等运行时才出一堆难懂的错
        raise ValueError("OfflineDataService MYSQL_DSN must use mysql+asyncmy")
    return create_async_engine(
        dsn,
        pool_pre_ping=True,  # 借连接前先 ping 一下，避免拿到已经被 MySQL 断掉的死连接
        pool_recycle=1800,  # 连接最多复用 30 分钟就重建，绕开 MySQL 的 wait_timeout 自动断连
    )

# 创建会话工厂：传引擎进去，以后每次 session_factory() 就是一个新会话
def session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    # expire_on_commit=False：commit 之后对象属性还能直接读，不会因为会话过期又去查一次库
    return async_sessionmaker(engine, expire_on_commit=False)
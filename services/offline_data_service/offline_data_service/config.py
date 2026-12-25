"""OfflineDataService runtime settings."""
# 离线数据服务的配置类：字段全是从环境变量 / .env 里读，读到什么就用什么
# 继承 FoundationSettings，通用的读取规则（.env、大小写不敏感）不用自己再写一遍

from typing import Literal  # Literal：限定字段只能取列出来的几个值

from xunzhou.foundation.settings import FoundationSettings  # 配置基类：自带 .env 读取
from pydantic import Field, SecretStr  # Field：默认值/范围约束；SecretStr：打印时自动打码的敏感串

# 离线数据服务的配置：一个字段对应一个环境变量，变量名就是字段名（大小写不敏感）
class OfflineSettings(FoundationSettings):
    # 服务名：注册到 Nacos 用的名字，别的服务靠它找到本服务
    service_name: str = "OfflineDataService"
    # 监听地址：0.0.0.0 表示所有网卡都能连（容器里必须这样，否则外部访问不到）
    service_host: str = "0.0.0.0"  # noqa: S104
    # 对外公布的地址：写进 Nacos 的 IP；容器里不能写 127.0.0.1，否则别人连的是它自己
    service_advertise_host: str = "127.0.0.1"
    # 服务端口：默认 8103，只能填 1~65535
    service_port: int = Field(default=8103, gt=0, le=65_535)
    # 日志级别：只能是这五个值之一，写别的一启动就报错
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    # MySQL 连接串：没有默认值，必须配，否则启动直接失败
    mysql_dsn: str
    # Redis 地址：同样必填
    redis_url: str
    # Redis 库号：默认用第 2 个库，和其它服务错开，避免 key 串门
    redis_db: int = 2
    # Kafka 地址：必填，消费消息靠它
    kafka_bootstrap_servers: str
    # Kafka 客户端ID：日志/监控里用来区分是哪个服务连上来的
    kafka_client_id: str = "xunzhou-offline-data"
    # Canal 的 CDC 主题名：监听 MySQL binlog 变更用的主题
    canal_cdc_topic: str = "xunzhou-cdc"
    # 用户令牌密钥：至少 32 位，用来校验前端带来的 JWT
    jwt_secret: SecretStr = Field(min_length=32)
    # 密钥编码方式：raw 直接当字符串用，base64 先解码再当密钥
    jwt_key_encoding: Literal["raw", "base64"] = "raw"
    # Nacos 地址：服务注册 / 发现用
    nacos_server_addr: str
    # Nacos 命名空间：默认空，表示 public
    nacos_namespace: str = ""
    # Nacos 用户名：没有就留空
    nacos_username: str | None = None
    # Nacos 密码：敏感信息，打印配置时会显示成 ********
    nacos_password: SecretStr | None = None
    # Nacos 缓存目录：本地存一份服务列表，Nacos 短暂挂掉时还能靠缓存顶着
    nacos_cache_dir: str
    # Nacos 日志目录
    nacos_log_dir: str
    # 热存储保留天数：消息在 Redis 里留几天，默认 7 天
    hot_retention_days: int = Field(default=7, gt=0)
    # 历史消息默认条数：查询接口不传 limit 时用这个值，限制在 1~100
    history_default_limit: int = Field(default=20, gt=0, le=100)
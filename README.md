# 讯舟 IM (XunZhouIM)

[![CI](https://github.com/XWT-git-web/xunzhou-im/actions/workflows/ci.yml/badge.svg)](https://github.com/XWT-git-web/xunzhou-im/actions/workflows/ci.yml)
![Python 3.13](https://img.shields.io/badge/python-3.13-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-0.116+-009688?logo=fastapi&logoColor=white)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**讯舟 IM（XunZhouIM）** 是一个基于 Python 3.13 + FastAPI + asyncio 构建的分布式即时通信与高并发红包微服务后端系统。项目采用 `uv` Workspace Monorepo 架构，围绕**分布式长连接路由与跨节点投递**、**Kafka 异步解耦与冷热消息存储**、**高并发红包原子抢占与账务一致性**三大核心工程场景进行设计与实现。

---

## 核心特性

### 1. 分布式实时通信与跨节点投递 (`realtime_service`)
- **直连长连接与服务发现**：基于 Nacos 动态发现健康实时节点，登录时按用户 ID 经一致性哈希路由下发实时节点 WebSocket 地址（`wsUri` / `/ws/im`），客户端直连长连接节点，避免网关持有海量长连接。
- **连接归属与防误删保护**：本地通过 `ConnectionManager` 管理当前节点连接，并在 Redis 维护 `realtime:connection:{user_id}`（含 `instanceId`、`connectionId`、`connectedAt` 与 TTL）。旧连接下线时通过 Lua 脚本比对 `instanceId` 与 `connectionId` 后才释放归属，避免旧连接退出误清重连后的新归属。
- **跨实例路由投递**：`DeliveryBus` 查询 Redis 归属信息，本地归属直接推送，跨节点通过 Redis Pub/Sub（`realtime:deliver:{instance_id}`）精准转发至目标实例。

### 2. 微服务拆分与 Kafka 异步解耦 (`gateway` / `user_service` / `offline_data_service`)
- **统一 API 网关**：`gateway` 负责 JWT 鉴权、CORS、基于 Nacos 的上游实例发现以及基于 `httpx` 异步长连接池的反向代理与流式转发。
- **Kafka 双主题事务发布**：实时节点入站消息通过 `AIOKafkaProducer` 事务同时写入存储主题（STORE）与推送主题（PUSH），将在线实时推送与持久化存储彻底解耦。
- **多消费者职责隔离**：实时消费端按实例独立消费并投递在线消息；离线存储与 Canal CDC 消费端采用手动位移提交，确保消息持久化成功后再提交 offset。

### 3. 冷热分层存储与 CDC 缓存修复 (`offline_data_service`)
- **MySQL 持久事实 + Redis ZSet 7 天热历史**：消息优先幂等落库 MySQL（`INSERT ... ON DUPLICATE KEY UPDATE` 防重复），同时写入以会话为维度、毫秒时间戳为 score 的 Redis ZSet 热缓存并裁剪过期窗口。
- **Canal Binlog 补写机制**：`xunzhou-offline-cdc-worker` 消费 Canal 采集的 `XunZhouIM.message` 表 `INSERT` 事件，对缓存遗漏消息进行异步补写修复。
- **冷热融合查询与越权校验**：历史消息与离线补拉先校验会话成员资格，按 7 天热窗口边界融合查询 Redis 与 MySQL，并按 `message_id` 去重及时间排序返回。

### 4. 高并发红包系统与资金一致性 (`red_packet_service`)
- **整数分预分配算法**：所有资金运算均采用整数「分」避免浮点精度误差。普通红包使用 `divmod` 均分余数；拼手气红包采用保底 1 分 + 随机切点排序打散算法（`SystemRandom`），预计算写入 Redis List，严格保证总金额守恒。
- **Lua 原子抢占**：领取路径在校验红包状态与领取资格后，通过 Redis Lua 脚本原子完成判重（Hash `HEXISTS`）、弹出一份金额（List `LPOP`）、记录领取结果（Hash `HSET`）及末份完成标识判断。
- **事务结算、Outbox 与对账**：抢占后在 MySQL 事务内对红包记录行锁串行化（`SELECT ... FOR UPDATE`），完成防重检查、领取记录落库、余额原子更新、流水记录与同事务 Outbox 事件写入；提供 `reconcile_claims` 补偿与 `Reconciler.audit` 资金守恒对账。
- **双 ZSet 租约延迟退款**：使用待到期 ZSet 与处理中 ZSet（带租约 TTL）配合 Lua 原子认领脚本，投递过期退款事件并支持失败回退重试，结合数据库行锁与终态检查保证领取与过期退款并发安全。

### 5. 工程化、自动化测试与可观测性
- **共享契约与基础库**：`xunzhou-contracts` 统一跨服务 HTTP / WebSocket / Kafka 事件模型与错误码；`xunzhou-foundation` 提供 Snowflake 分布式 ID（带租约）、JWT 与服务间鉴权、Nacos 客户端、结构化日志、Prometheus 指标与 OpenTelemetry 链路追踪。
- **测试与 CI**：内置 `pytest` 核心单测（覆盖红包守恒分配、Snowflake 时钟回拨与单调性、JWT/Argon2 安全校验、契约序列化与一致性哈希路由）及 GitHub Actions 自动化验证流水线。
- **生产编排与监控栈**：提供统一多阶段 Python Docker 镜像、`docker-compose.prod.yml` 全栈编排（MySQL / Redis / MinIO / ZooKeeper / Kafka / Nacos / Canal / Caddy / Prometheus / Grafana）以及告警规则与 Grafana 看板配置。

---

## 系统架构

```mermaid
flowchart LR
    Client["Client (HTTP / WebSocket)"]

    subgraph Edge["接入层"]
        Caddy["Caddy (TLS / Reverse Proxy)"]
        Gateway["Gateway (:10010)"]
    end

    subgraph Services["微服务集群"]
        UserSvc["UserService (:8101)<br/>认证 / 好友 / 群组 / 节点路由"]
        RealtimeSvc["RealTimeService (:9101)<br/>WebSocket / 连接归属 / PubSub投递"]
        OfflineSvc["OfflineDataService (:8103)<br/>冷热历史 / 离线补拉 / CDC修复"]
        RedPacketSvc["RedPacketService (:8104)<br/>红包预分配 / Lua抢占 / 结算退款对账"]
    end

    subgraph Infra["基础设施与可观测性"]
        Nacos["Nacos (服务发现)"]
        MySQL["MySQL 8 (持久化 + Outbox)"]
        Redis["Redis (归属 / PubSub / 7天ZSet / 红包Lua)"]
        Kafka["Kafka (STORE / PUSH / CDC / Outbox)"]
        Canal["Canal (MySQL Binlog -> Kafka)"]
        MinIO["MinIO (对象存储)"]
        Obs["Prometheus + Grafana + OTel"]
    end

    Client -->|HTTP| Caddy --> Gateway
    Client -->|WebSocket 直连 /ws/im| RealtimeSvc
    Gateway --> UserSvc & OfflineSvc & RedPacketSvc
    Gateway -.-> Nacos
    UserSvc & RealtimeSvc & OfflineSvc & RedPacketSvc -.-> Nacos
    RealtimeSvc -->|事务双写 STORE / PUSH| Kafka
    RealtimeSvc <-->|归属 & 跨节点 Pub/Sub| Redis
    Kafka --> OfflineSvc & RealtimeSvc & RedPacketSvc
    MySQL --> Canal --> Kafka
    UserSvc & OfflineSvc & RedPacketSvc --> MySQL & Redis
    UserSvc --> MinIO
    Services --> Obs
```

---

## 目录结构

```text
xunzhou-im/
├── pyproject.toml                   # uv workspace 根配置 (Python 3.13)
├── uv.lock                          # 依赖锁定文件
├── Makefile                         # 本地开发与测试常用指令
├── .env.example                     # 公共环境变量模板
├── .github/workflows/ci.yml         # GitHub Actions 自动化测试与校验
├── packages/
│   ├── contracts/                   # 跨服务契约：HTTP / WS / Kafka 事件 / 错误码
│   │   └── xunzhou/contracts/
│   └── foundation/                  # 基础设施库：Nacos / Snowflake / JWT / OTel / Metrics
│       └── xunzhou/foundation/
├── services/
│   ├── gateway/                     # API 网关（鉴权、路由、反向代理）
│   ├── user_service/                # 用户、好友、群组、通知与 Outbox 投递
│   ├── realtime_service/            # WebSocket 接入、连接管理、跨实例投递
│   ├── offline_data_service/        # 消息持久化、Canal CDC 补写、冷热历史查询
│   └── red_packet_service/          # 红包发放、Lua 原子领取、账务结算、延迟退款与对账
├── migrations/
│   └── mysql/                       # Alembic 数据库迁移脚本（用户域 / 红包域 / 离线消息域）
├── tests/                           # 核心领域单元测试（pytest）
└── deploy/
    ├── docker/                      # 多阶段 Python 生产 Dockerfile
    ├── compose/                     # 全栈 docker-compose.prod.yml 与 Caddyfile
    ├── env-templates/               # 各微服务独立环境变量模板
    └── observability/               # Prometheus / Alerts / Grafana Provisioning 与看板
```

---

## 服务清单与启动入口

| 服务模块 | 默认端口 | CLI 启动命令 | 职责说明 |
| :--- | :--- | :--- | :--- |
| `gateway` | `10010` | `xunzhou-gateway-api` | 统一 HTTP 入口、JWT 鉴权、Nacos 服务路由转发 |
| `user_service` | `8101` | `xunzhou-user-api`<br>`xunzhou-user-worker`<br>`xunzhou-user-scheduler` | 认证、联系人、群组、实时节点分配、Outbox 发布与好友申请调度 |
| `realtime_service` | `9101` | `xunzhou-realtime-api`<br>`xunzhou-realtime-worker` | WebSocket 长连接（`/ws/im`）、Redis 归属管理、Kafka 事务发消息与跨节点投递 |
| `offline_data_service` | `8103` | `xunzhou-offline-api`<br>`xunzhou-offline-worker`<br>`xunzhou-offline-cdc-worker` | 消息落库、7 天 Redis 热历史、Canal Binlog 补写与冷热融合查询 |
| `red_packet_service` | `8104` | `xunzhou-red-packet-api`<br>`xunzhou-red-packet-worker`<br>`xunzhou-red-packet-scheduler` | 红包预分配、Lua 原子抢占、MySQL 事务结算、延迟退款调度与对账 |

---

## 快速开始

### 环境要求
- Python `3.13.x`
- [uv](https://docs.astral.sh/uv/)（包管理与 Workspace 工具）
- Docker & Docker Compose（用于运行 MySQL、Redis、Kafka、Nacos、MinIO、Canal 等基础设施）

### 1. 安装依赖与运行测试

```bash
make sync
make test
make check
```

### 2. 配置环境变量

复制公共模板和各服务模板并填写真实凭据（本地 `.env` 与 `.env.d/` 已被 `.gitignore` 忽略，请勿提交真实密钥）：

```bash
cp .env.example .env
mkdir -p .env.d
cp deploy/env-templates/gateway.env.example .env.d/gateway.env
cp deploy/env-templates/user.env.example .env.d/user.env
cp deploy/env-templates/realtime.env.example .env.d/realtime.env
cp deploy/env-templates/offline.env.example .env.d/offline.env
cp deploy/env-templates/red-packet.env.example .env.d/red-packet.env
```

### 3. 执行数据库迁移

确保 MySQL 已创建 `XunZhouIM` 数据库并配置 `MYSQL_DSN` 后，执行 Alembic 迁移：

```bash
make migrate
```

### 4. 本地启动各服务进程

```bash
uv run xunzhou-user-api
uv run xunzhou-realtime-api
uv run xunzhou-offline-api
uv run xunzhou-red-packet-api
uv run xunzhou-gateway-api
```

按需启动对应的异步 Worker 与调度器：

```bash
uv run xunzhou-user-worker
uv run xunzhou-user-scheduler
uv run xunzhou-realtime-worker
uv run xunzhou-offline-worker
uv run xunzhou-offline-cdc-worker
uv run xunzhou-red-packet-worker
uv run xunzhou-red-packet-scheduler
```

### 5. 生产容器化部署

```bash
# 1. 构建统一 Python 运行镜像
export IMAGE_SHA=$(git rev-parse --short HEAD)
make build

# 2. 准备生产环境配置文件
cp deploy/compose/.env.prod.example deploy/compose/.env.prod
# 按注释配置 COMPOSE_ENV_DIR 下的各服务 .env 文件（建议权限 0600）

# 3. 启动全栈服务与可观测性组件
docker compose --env-file deploy/compose/.env.prod -f deploy/compose/docker-compose.prod.yml up -d
```

---

## 技术栈

- **语言与框架**：Python 3.13, FastAPI, Starlette, Pydantic v2, SQLAlchemy 2 (asyncmy), Alembic, httpx, pytest, uv
- **存储与中间件**：MySQL 8, Redis (Lua / ZSet / PubSub), Apache Kafka (aiokafka), Canal CDC, MinIO, Nacos
- **部署与可观测性**：Docker, Docker Compose, Caddy, Prometheus, Grafana, OpenTelemetry, GitHub Actions

---

## Author & License

Maintained by [@XWT-git-web](https://github.com/XWT-git-web).  
本项目基于 [MIT License](LICENSE) 开源。

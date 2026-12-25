# Migrations

表结构只由独立的迁移任务改，API、Worker、Scheduler 启动时都不建表、不删表。

版本文件一律用 autogenerate 对照模型生成，审阅后再执行，不手写，也不改已经执行过的版本文件：

```bash
生成新版本的命令：`MYSQL_DSN='mysql+asyncmy://<user>:<password>@<host>:<port>/XunZhouIM' uv run --all-packages alembic -c migrations/mysql/alembic.ini revision --autogenerate --rev-id <日期_序号> -m "<说明>"`
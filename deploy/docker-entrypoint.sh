#!/bin/sh
# 后端容器入口：先执行数据库迁移，再启动应用。
# 迁移失败时容器直接退出，让 restart: unless-stopped / 编排健康检查接管。
set -e

echo "[entrypoint] alembic upgrade head ..."
alembic upgrade head

echo "[entrypoint] starting: $@"
exec "$@"

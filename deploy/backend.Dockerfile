FROM python:3.12-slim

WORKDIR /app

COPY backend/requirements.txt /app/backend/requirements.txt
RUN pip install --no-cache-dir -r /app/backend/requirements.txt

COPY sdk /app/sdk
COPY core /app/core
RUN pip install --no-cache-dir -e /app/sdk -e /app/core

COPY backend /app/backend

# 启动前执行数据库迁移（需要 COLLECTOR_DATABASE_URL 已就绪）
COPY deploy/docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh
# 兼容 Windows 上检出为 CRLF 的脚本：去除 \r 后再加执行位
RUN sed -i 's/\r$//' /usr/local/bin/docker-entrypoint.sh && chmod +x /usr/local/bin/docker-entrypoint.sh

WORKDIR /app/backend
EXPOSE 8000
ENTRYPOINT ["docker-entrypoint.sh"]
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]

"""应用配置。所有项可用 COLLECTOR_ 前缀的环境变量覆盖。"""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict

BACKEND_DIR = Path(__file__).resolve().parent.parent
ROOT_DIR = BACKEND_DIR.parent


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="COLLECTOR_",
        env_file=(ROOT_DIR / ".env", BACKEND_DIR / ".env"),
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_name: str = "多任务数据采集平台"
    api_prefix: str = "/api"
    debug: bool = False

    # 数据库
    database_url: str = f"sqlite:///{(BACKEND_DIR / 'data' / 'collector.db').as_posix()}"
    auto_create_tables: bool = True

    # 跨域
    cors_origins: str = "http://127.0.0.1:5173,http://localhost:5173"

    # 存储：local | s3
    storage_backend: str = "local"
    storage_local_root: str = str(BACKEND_DIR / "data" / "storage")
    s3_endpoint: str = "http://127.0.0.1:9000"
    s3_bucket: str = "collector"
    s3_access_key: str = "minioadmin"
    s3_secret_key: str = "minioadmin"
    s3_region: str = "us-east-1"

    # 上传
    max_upload_mb: int = 50

    # Worker 心跳超时秒数，超过后分片被回收重新排队
    worker_stale_seconds: int = 90

    # 批次拆分超时秒数，超过后批次标记失败
    split_stale_seconds: int = 600

    # Redis 就绪队列；为空时 Worker 通过数据库轮询领取
    redis_url: str = ""

    # 是否启动进程内调度线程（测试环境可关闭）
    scheduler_enabled: bool = True

    # 数据源密钥加密（Fernet key）
    secret_key: str = ""

    # 告警：Webhook（企业微信/钉钉/飞书或自有服务），留空则只记录不发
    alert_webhook_url: str = ""
    alert_stall_seconds: int = 1800

    # 访问令牌：非空时 /api/* 需要 X-API-Token 头（兼容模式）
    auth_token: str = ""

    # RBAC：开启后使用用户登录（Bearer 令牌），关闭时沿用单一访问令牌
    rbac_enabled: bool = False
    admin_username: str = "admin"
    admin_password: str = "admin123"
    token_ttl_hours: int = 12

    @property
    def cors_origin_list(self) -> list[str]:
        return [item.strip() for item in self.cors_origins.split(",") if item.strip()]

    @property
    def max_upload_bytes(self) -> int:
        return self.max_upload_mb * 1024 * 1024


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
"""平台元数据模型。

时间统一存为不带时区的 UTC；JSON 字段在 PostgreSQL 上使用 JSONB。
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Any, Optional

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    CheckConstraint,
    Date,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    text,
    true,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column, relationship

from .db import Base

JSONType = JSON().with_variant(JSONB(), "postgresql")


def utcnow() -> datetime:
    """不带时区的 UTC 时间，兼容 SQLite 与 PostgreSQL。"""
    return datetime.now(timezone.utc).replace(tzinfo=None)


class TimestampMixin:
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow, onupdate=utcnow, nullable=False)


# --------------------------------------------------------------------------- 分组


class TaskGroup(TimestampMixin, Base):
    __tablename__ = "task_group"

    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(String(100), nullable=False)
    parent_id: Mapped[Optional[int]] = mapped_column(ForeignKey("task_group.id", ondelete="SET NULL"))
    description: Mapped[Optional[str]] = mapped_column(Text)
    sort_order: Mapped[int] = mapped_column(Integer, default=0, nullable=False)

    parent: Mapped[Optional["TaskGroup"]] = relationship(
        "TaskGroup", remote_side="TaskGroup.id", back_populates="children"
    )
    children: Mapped[list["TaskGroup"]] = relationship(
        "TaskGroup", back_populates="parent", order_by="TaskGroup.sort_order"
    )


# --------------------------------------------------------------------------- 任务包


class TaskPackage(TimestampMixin, Base):
    __tablename__ = "task_package"
    __table_args__ = (UniqueConstraint("name", "version", name="uq_package_name_version"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    version: Mapped[str] = mapped_column(String(32), nullable=False)
    type: Mapped[str] = mapped_column(String(16), nullable=False)
    description: Mapped[Optional[str]] = mapped_column(Text)
    entry: Mapped[str] = mapped_column(String(255), nullable=False)
    manifest: Mapped[dict[str, Any]] = mapped_column(JSONType, default=dict, nullable=False)
    file_uri: Mapped[str] = mapped_column(String(512), nullable=False)
    file_size: Mapped[int] = mapped_column(BigInteger, default=0, nullable=False)
    checksum: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    status: Mapped[str] = mapped_column(String(16), default="pending", server_default="pending", nullable=False)
    approved_at: Mapped[Optional[datetime]] = mapped_column(DateTime)
    approved_by: Mapped[Optional[str]] = mapped_column(String(64))
    signature: Mapped[Optional[str]] = mapped_column(String(128))


# --------------------------------------------------------------------------- 数据源


class DataSource(TimestampMixin, Base):
    __tablename__ = "data_source"

    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(String(100), nullable=False, unique=True)
    kind: Mapped[str] = mapped_column(String(32), nullable=False)
    description: Mapped[Optional[str]] = mapped_column(Text)
    # 非敏感连接信息：host / port / database / username / options
    conn_json: Mapped[dict[str, Any]] = mapped_column(JSONType, default=dict, nullable=False)
    # 加密后的密码等敏感信息
    secret_encrypted: Mapped[Optional[str]] = mapped_column(Text)


# --------------------------------------------------------------------------- 任务


class Task(TimestampMixin, Base):
    __tablename__ = "task"

    id: Mapped[int] = mapped_column(primary_key=True)
    group_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("task_group.id", ondelete="SET NULL"), index=True
    )
    name: Mapped[str] = mapped_column(String(100), nullable=False)
    description: Mapped[Optional[str]] = mapped_column(Text)
    package_id: Mapped[int] = mapped_column(
        ForeignKey("task_package.id", ondelete="RESTRICT"), nullable=False, index=True
    )

    params: Mapped[dict[str, Any]] = mapped_column(JSONType, default=dict, nullable=False)
    split_strategy: Mapped[dict[str, Any]] = mapped_column(JSONType, default=dict, nullable=False)

    data_source_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("data_source.id", ondelete="SET NULL")
    )
    target_table: Mapped[Optional[str]] = mapped_column(String(128))
    write_mode: Mapped[str] = mapped_column(String(16), default="upsert", nullable=False)

    retry_policy: Mapped[dict[str, Any]] = mapped_column(JSONType, default=dict, nullable=False)
    timeout_s: Mapped[int] = mapped_column(Integer, default=3600, nullable=False)
    concurrency: Mapped[int] = mapped_column(Integer, default=1, nullable=False)
    enabled: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)

    group: Mapped[Optional["TaskGroup"]] = relationship()
    package: Mapped["TaskPackage"] = relationship()
    data_source: Mapped[Optional["DataSource"]] = relationship()


# --------------------------------------------------------------------------- 调度


class Schedule(TimestampMixin, Base):
    __tablename__ = "schedule"
    __table_args__ = (
        CheckConstraint(
            "task_id IS NOT NULL OR workflow_id IS NOT NULL",
            name="ck_schedule_target",
        ),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    task_id: Mapped[Optional[int]] = mapped_column(ForeignKey("task.id", ondelete="CASCADE"))
    workflow_id: Mapped[Optional[int]] = mapped_column(ForeignKey("workflow.id", ondelete="CASCADE"))
    kind: Mapped[str] = mapped_column(String(16), nullable=False)  # cron | interval | once
    expr: Mapped[str] = mapped_column(String(128), nullable=False)
    next_run_at: Mapped[Optional[datetime]] = mapped_column(DateTime)
    last_run_at: Mapped[Optional[datetime]] = mapped_column(DateTime)
    skip_if_running: Mapped[bool] = mapped_column(
        Boolean, default=True, nullable=False, server_default=true()
    )
    last_batch_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    last_status: Mapped[Optional[str]] = mapped_column(String(255))
    enabled: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)


# --------------------------------------------------------------------------- 工作流


class Workflow(TimestampMixin, Base):
    __tablename__ = "workflow"

    id: Mapped[int] = mapped_column(primary_key=True)
    group_id: Mapped[Optional[int]] = mapped_column(ForeignKey("task_group.id", ondelete="SET NULL"))
    name: Mapped[str] = mapped_column(String(100), nullable=False)
    description: Mapped[Optional[str]] = mapped_column(Text)
    dag: Mapped[dict[str, Any]] = mapped_column(JSONType, default=dict, nullable=False)
    timeout_s: Mapped[int] = mapped_column(Integer, default=0, server_default="0", nullable=False)
    enabled: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)


class WorkflowRun(TimestampMixin, Base):
    __tablename__ = "workflow_run"

    id: Mapped[int] = mapped_column(primary_key=True)
    workflow_id: Mapped[int] = mapped_column(
        ForeignKey("workflow.id", ondelete="CASCADE"), nullable=False, index=True
    )
    status: Mapped[str] = mapped_column(String(16), default="pending", nullable=False)
    trigger_kind: Mapped[str] = mapped_column(String(16), default="schedule", nullable=False)
    stats: Mapped[dict[str, Any]] = mapped_column(JSONType, default=dict, nullable=False)
    error: Mapped[Optional[str]] = mapped_column(Text)
    started_at: Mapped[Optional[datetime]] = mapped_column(DateTime)
    finished_at: Mapped[Optional[datetime]] = mapped_column(DateTime)


# --------------------------------------------------------------------------- 批次与分片


class Batch(TimestampMixin, Base):
    __tablename__ = "batch"
    __table_args__ = (Index("ix_batch_task_created", "task_id", "created_at"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    task_id: Mapped[int] = mapped_column(
        ForeignKey("task.id", ondelete="CASCADE"), nullable=False, index=True
    )
    workflow_run_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("workflow_run.id", ondelete="SET NULL")
    )
    replay_of_id: Mapped[Optional[int]] = mapped_column(ForeignKey("batch.id", ondelete="SET NULL"))
    backfill_id: Mapped[Optional[int]] = mapped_column(ForeignKey("backfill.id", ondelete="SET NULL"))
    trigger_kind: Mapped[str] = mapped_column(String(16), default="manual", nullable=False)
    status: Mapped[str] = mapped_column(String(16), default="pending", nullable=False)
    params_snapshot: Mapped[dict[str, Any]] = mapped_column(JSONType, default=dict, nullable=False)
    input_spec: Mapped[dict[str, Any]] = mapped_column(
        JSONType, default=dict, server_default=text("'{}'"), nullable=False
    )
    total_shards: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    done_shards: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    failed_shards: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    record_count: Mapped[int] = mapped_column(BigInteger, default=0, nullable=False)
    split_info: Mapped[dict[str, Any]] = mapped_column(
        JSONType, default=dict, server_default=text("'{}'"), nullable=False
    )
    error: Mapped[Optional[str]] = mapped_column(Text)
    started_at: Mapped[Optional[datetime]] = mapped_column(DateTime)
    finished_at: Mapped[Optional[datetime]] = mapped_column(DateTime)

    task: Mapped["Task"] = relationship()
    shards: Mapped[list["Shard"]] = relationship("Shard", back_populates="batch")


class Shard(TimestampMixin, Base):
    __tablename__ = "shard"
    __table_args__ = (
        Index("ix_shard_batch_status", "batch_id", "status"),
        Index("ix_shard_status_retry", "status", "next_retry_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    batch_id: Mapped[int] = mapped_column(
        ForeignKey("batch.id", ondelete="CASCADE"), nullable=False
    )
    parent_shard_id: Mapped[Optional[int]] = mapped_column(ForeignKey("shard.id", ondelete="SET NULL"))
    split_level: Mapped[int] = mapped_column(Integer, default=0, server_default="0", nullable=False)
    condition: Mapped[dict[str, Any]] = mapped_column(JSONType, default=dict, nullable=False)
    estimated_count: Mapped[Optional[int]] = mapped_column(BigInteger)
    status: Mapped[str] = mapped_column(String(16), default="pending", nullable=False)
    attempt: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    next_retry_at: Mapped[Optional[datetime]] = mapped_column(DateTime)
    checkpoint: Mapped[dict[str, Any]] = mapped_column(JSONType, default=dict, nullable=False)
    record_count: Mapped[int] = mapped_column(BigInteger, default=0, nullable=False)
    worker_id: Mapped[Optional[str]] = mapped_column(String(64))
    error_message: Mapped[Optional[str]] = mapped_column(Text)
    heartbeat_at: Mapped[Optional[datetime]] = mapped_column(DateTime)
    started_at: Mapped[Optional[datetime]] = mapped_column(DateTime)
    finished_at: Mapped[Optional[datetime]] = mapped_column(DateTime)

    batch: Mapped["Batch"] = relationship("Batch", back_populates="shards")


class ShardAttempt(TimestampMixin, Base):
    __tablename__ = "shard_attempt"

    id: Mapped[int] = mapped_column(primary_key=True)
    shard_id: Mapped[int] = mapped_column(
        ForeignKey("shard.id", ondelete="CASCADE"), nullable=False, index=True
    )
    attempt_no: Mapped[int] = mapped_column(Integer, nullable=False)
    worker_id: Mapped[Optional[str]] = mapped_column(String(64))
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    records: Mapped[int] = mapped_column(BigInteger, default=0, nullable=False)
    error_trace: Mapped[Optional[str]] = mapped_column(Text)
    log_uri: Mapped[Optional[str]] = mapped_column(String(512))
    started_at: Mapped[Optional[datetime]] = mapped_column(DateTime)
    finished_at: Mapped[Optional[datetime]] = mapped_column(DateTime)


# --------------------------------------------------------------------------- Worker


class Worker(TimestampMixin, Base):
    __tablename__ = "worker"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    hostname: Mapped[str] = mapped_column(String(128), default="", nullable=False)
    platform: Mapped[str] = mapped_column(String(32), default="", nullable=False)
    tags: Mapped[list[str]] = mapped_column(JSONType, default=list, nullable=False)
    slots: Mapped[int] = mapped_column(Integer, default=1, nullable=False)
    active_shards: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    last_seen_at: Mapped[Optional[datetime]] = mapped_column(DateTime)


# --------------------------------------------------------------------------- 数据集


class Dataset(TimestampMixin, Base):
    __tablename__ = "dataset"
    __table_args__ = (
        UniqueConstraint("data_source_id", "table_name", name="uq_dataset_source_table"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    data_source_id: Mapped[int] = mapped_column(
        ForeignKey("data_source.id", ondelete="CASCADE"), nullable=False
    )
    task_id: Mapped[Optional[int]] = mapped_column(ForeignKey("task.id", ondelete="SET NULL"))
    table_name: Mapped[str] = mapped_column(String(128), nullable=False)
    schema_def: Mapped[dict[str, Any]] = mapped_column("schema", JSONType, default=dict, nullable=False)
    schema_version: Mapped[int] = mapped_column(Integer, default=1, nullable=False)
    record_count: Mapped[int] = mapped_column(BigInteger, default=0, nullable=False)

# --------------------------------------------------------------------------- 告警


class Notification(TimestampMixin, Base):
    __tablename__ = "notification"

    id: Mapped[int] = mapped_column(primary_key=True)
    level: Mapped[str] = mapped_column(String(16), default="info", nullable=False)
    kind: Mapped[str] = mapped_column(String(32), nullable=False)
    title: Mapped[str] = mapped_column(String(200), nullable=False)
    message: Mapped[str] = mapped_column(Text, nullable=False)
    batch_id: Mapped[Optional[int]] = mapped_column(ForeignKey("batch.id", ondelete="SET NULL"))
    workflow_run_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("workflow_run.id", ondelete="SET NULL")
    )
    channel: Mapped[str] = mapped_column(String(32), default="webhook", nullable=False)
    delivered: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    error: Mapped[Optional[str]] = mapped_column(Text)


# --------------------------------------------------------------------------- 回填


class Backfill(TimestampMixin, Base):
    __tablename__ = "backfill"

    id: Mapped[int] = mapped_column(primary_key=True)
    task_id: Mapped[int] = mapped_column(
        ForeignKey("task.id", ondelete="CASCADE"), nullable=False, index=True
    )
    param_name: Mapped[str] = mapped_column(String(64), nullable=False)
    date_from: Mapped[date] = mapped_column(Date, nullable=False)
    date_to: Mapped[date] = mapped_column(Date, nullable=False)
    step_days: Mapped[int] = mapped_column(Integer, default=1, nullable=False)
    total_batches: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    error: Mapped[Optional[str]] = mapped_column(Text)


# --------------------------------------------------------------------------- 事件触发器


class Trigger(TimestampMixin, Base):
    __tablename__ = "trigger"
    __table_args__ = (
        CheckConstraint(
            "task_id IS NOT NULL OR workflow_id IS NOT NULL",
            name="ck_trigger_target",
        ),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(String(100), nullable=False)
    task_id: Mapped[Optional[int]] = mapped_column(ForeignKey("task.id", ondelete="CASCADE"))
    workflow_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("workflow.id", ondelete="CASCADE")
    )
    kind: Mapped[str] = mapped_column(String(16), nullable=False)  # webhook | file
    token: Mapped[str] = mapped_column(String(64), unique=True, nullable=False, index=True)
    directory: Mapped[Optional[str]] = mapped_column(String(512))
    pattern: Mapped[str] = mapped_column(String(128), default="*", nullable=False)
    param_name: Mapped[str] = mapped_column(String(64), default="file_path", nullable=False)
    params: Mapped[dict[str, Any]] = mapped_column(JSONType, default=dict, nullable=False)
    seen_files: Mapped[list[str]] = mapped_column(JSONType, default=list, nullable=False)
    enabled: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    last_fired_at: Mapped[Optional[datetime]] = mapped_column(DateTime)
    last_status: Mapped[Optional[str]] = mapped_column(String(255))


# --------------------------------------------------------------------------- 异步导出


class ExportJob(TimestampMixin, Base):
    __tablename__ = "export_job"

    id: Mapped[int] = mapped_column(primary_key=True)
    batch_id: Mapped[int] = mapped_column(
        ForeignKey("batch.id", ondelete="CASCADE"), nullable=False, index=True
    )
    format: Mapped[str] = mapped_column(String(16), nullable=False)
    status: Mapped[str] = mapped_column(String(16), default="pending", nullable=False)
    rows: Mapped[int] = mapped_column(BigInteger, default=0, nullable=False)
    file_uri: Mapped[Optional[str]] = mapped_column(String(512))
    error: Mapped[Optional[str]] = mapped_column(Text)
    finished_at: Mapped[Optional[datetime]] = mapped_column(DateTime)


# --------------------------------------------------------------------------- 运行时租约


class RuntimeLease(TimestampMixin, Base):
    __tablename__ = "runtime_lease"

    name: Mapped[str] = mapped_column(String(64), primary_key=True)
    owner: Mapped[str] = mapped_column(String(128), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)


# --------------------------------------------------------------------------- 用户与审计


class User(TimestampMixin, Base):
    __tablename__ = "app_user"

    id: Mapped[int] = mapped_column(primary_key=True)
    username: Mapped[str] = mapped_column(String(64), unique=True, nullable=False, index=True)
    password_hash: Mapped[str] = mapped_column(String(256), nullable=False)
    role: Mapped[str] = mapped_column(String(16), default="operator", nullable=False)
    enabled: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    last_login_at: Mapped[Optional[datetime]] = mapped_column(DateTime)


class AuditLog(Base):
    __tablename__ = "audit_log"
    __table_args__ = (Index("ix_audit_created", "created_at"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    actor: Mapped[str] = mapped_column(String(64), default="anonymous", nullable=False)
    role: Mapped[str] = mapped_column(String(16), default="anonymous", nullable=False)
    method: Mapped[str] = mapped_column(String(8), nullable=False)
    path: Mapped[str] = mapped_column(String(255), nullable=False)
    status_code: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    ip: Mapped[Optional[str]] = mapped_column(String(64))
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow, nullable=False)

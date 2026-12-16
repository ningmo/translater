"""API 请求/响应模型。"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator


# --------------------------------------------------------------------------- 分组


class GroupCreate(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    parent_id: int | None = None
    description: str | None = None
    sort_order: int = 0


class GroupUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=100)
    parent_id: int | None = None
    description: str | None = None
    sort_order: int | None = None


class GroupNode(BaseModel):
    id: int
    name: str
    parent_id: int | None = None
    description: str | None = None
    sort_order: int = 0
    created_at: datetime
    children: list["GroupNode"] = Field(default_factory=list)


# --------------------------------------------------------------------------- 任务包


class PackageOut(BaseModel):
    id: int
    name: str
    version: str
    type: str
    description: str | None = None
    entry: str
    checksum: str
    file_size: int
    file_uri: str
    params: list[dict[str, Any]] = Field(default_factory=list)
    limits: dict[str, Any] = Field(default_factory=dict)
    output: dict[str, Any] = Field(default_factory=dict)
    status: str = "pending"
    approved_at: datetime | None = None
    approved_by: str | None = None
    signature: str | None = None
    created_at: datetime
    updated_at: datetime


class PackageList(BaseModel):
    total: int
    items: list[PackageOut]


class ManifestPreview(BaseModel):
    """上传前的解包校验结果（不落库）。"""

    name: str
    version: str
    type: str
    description: str = ""
    params: list[dict[str, Any]] = Field(default_factory=list)
    limits: dict[str, Any] = Field(default_factory=dict)
    output: dict[str, Any] = Field(default_factory=dict)
    checksum: str
    file_size: int
    file_count: int


# --------------------------------------------------------------------------- 数据源


class DataSourceCreate(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    kind: str = Field(description="sqlite | postgresql | mysql | file")
    description: str | None = None
    conn: dict[str, Any] = Field(default_factory=dict)
    password: str | None = None
    skip_test: bool = False


class DataSourceUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=100)
    description: str | None = None
    conn: dict[str, Any] | None = None
    password: str | None = None


class DataSourceTestRequest(BaseModel):
    kind: str
    conn: dict[str, Any] = Field(default_factory=dict)
    password: str | None = None


class DataSourceTestResult(BaseModel):
    ok: bool
    message: str


class DataSourceOut(BaseModel):
    id: int
    name: str
    kind: str
    description: str | None = None
    conn: dict[str, Any] = Field(default_factory=dict)
    has_secret: bool = False
    url_preview: str | None = None
    created_at: datetime


# --------------------------------------------------------------------------- 任务


class RetryPolicy(BaseModel):
    max_attempts: int = Field(default=5, ge=1, le=20)
    backoff: Literal["exponential", "fixed"] = "exponential"
    base_s: int = Field(default=30, ge=1, le=86400)
    max_s: int = Field(default=1800, ge=1, le=86400)


class SplitStrategy(BaseModel):
    probe: bool = True
    static: bool = False
    dimensions: list[str] = Field(default_factory=list)
    max_shards: int = Field(default=200, ge=1, le=2000)
    max_depth: int = Field(default=8, ge=1, le=32)


class TaskCreate(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    package_id: int
    group_id: int | None = None
    description: str | None = None
    params: dict[str, Any] = Field(default_factory=dict)
    data_source_id: int | None = None
    target_table: str | None = None
    write_mode: Literal["upsert", "append"] = "upsert"
    retry_policy: RetryPolicy = Field(default_factory=RetryPolicy)
    split_strategy: SplitStrategy = Field(default_factory=SplitStrategy)
    timeout_s: int = Field(default=3600, ge=10, le=86400)
    concurrency: int = Field(default=1, ge=1, le=32)
    enabled: bool = True


class TaskUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=100)
    group_id: int | None = None
    description: str | None = None
    params: dict[str, Any] | None = None
    data_source_id: int | None = None
    target_table: str | None = None
    write_mode: Literal["upsert", "append"] | None = None
    retry_policy: RetryPolicy | None = None
    split_strategy: SplitStrategy | None = None
    timeout_s: int | None = Field(default=None, ge=10, le=86400)
    concurrency: int | None = Field(default=None, ge=1, le=32)
    enabled: bool | None = None


class TaskOut(BaseModel):
    id: int
    name: str
    description: str | None = None
    group_id: int | None = None
    package_id: int
    package_name: str | None = None
    package_version: str | None = None
    package_type: str | None = None
    params: dict[str, Any] = Field(default_factory=dict)
    data_source_id: int | None = None
    data_source_name: str | None = None
    target_table: str | None = None
    write_mode: str = "upsert"
    retry_policy: dict[str, Any] = Field(default_factory=dict)
    split_strategy: dict[str, Any] = Field(default_factory=dict)
    timeout_s: int = 3600
    concurrency: int = 1
    enabled: bool = True
    created_at: datetime


class TaskList(BaseModel):
    total: int
    items: list[TaskOut]


class RunTaskRequest(BaseModel):
    params_override: dict[str, Any] | None = None


class PreviewRequest(BaseModel):
    params: dict[str, Any] | None = None
    limit: int = Field(default=10, ge=1, le=100)


class PreviewOut(BaseModel):
    records: list[dict[str, Any]] = Field(default_factory=list)
    schema_def: dict[str, Any] = Field(default_factory=dict)
    sampled: int = 0
    elapsed_ms: int = 0


# --------------------------------------------------------------------------- 批次与分片


class BatchOut(BaseModel):
    id: int
    task_id: int
    task_name: str | None = None
    status: str
    trigger_kind: str
    replay_of_id: int | None = None
    backfill_id: int | None = None
    params_snapshot: dict[str, Any] = Field(default_factory=dict)
    total_shards: int = 0
    done_shards: int = 0
    failed_shards: int = 0
    record_count: int = 0
    split_info: dict[str, Any] = Field(default_factory=dict)
    error: str | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    created_at: datetime


class BatchList(BaseModel):
    total: int
    items: list[BatchOut]


class ShardOut(BaseModel):
    id: int
    batch_id: int
    parent_shard_id: int | None = None
    split_level: int = 0
    condition: dict[str, Any] = Field(default_factory=dict)
    status: str
    attempt: int = 0
    estimated_count: int | None = None
    record_count: int = 0
    worker_id: str | None = None
    error_message: str | None = None
    checkpoint: dict[str, Any] = Field(default_factory=dict)
    next_retry_at: datetime | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    updated_at: datetime


class BatchDetail(BatchOut):
    shards: list[ShardOut] = Field(default_factory=list)


class BackfillRequest(BaseModel):
    date_from: date
    date_to: date
    step_days: int = Field(default=1, ge=1, le=31)
    param_name: str = Field(default="date", min_length=1, max_length=64)


class BackfillOut(BaseModel):
    id: int
    task_id: int
    param_name: str
    date_from: date
    date_to: date
    step_days: int
    total_batches: int
    batch_ids: list[int] = Field(default_factory=list)
    created_at: datetime


class TriggerCreate(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    task_id: int | None = None
    workflow_id: int | None = None
    kind: Literal["webhook", "file"]
    directory: str | None = None
    pattern: str = "*"
    param_name: str = "file_path"
    params: dict[str, Any] = Field(default_factory=dict)
    enabled: bool = True


class TriggerUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=100)
    directory: str | None = None
    pattern: str | None = None
    param_name: str | None = None
    params: dict[str, Any] | None = None
    enabled: bool | None = None


class TriggerOut(BaseModel):
    id: int
    name: str
    task_id: int | None = None
    workflow_id: int | None = None
    target_name: str | None = None
    kind: str
    token: str
    webhook_url: str | None = None
    directory: str | None = None
    pattern: str = "*"
    param_name: str = "file_path"
    params: dict[str, Any] = Field(default_factory=dict)
    enabled: bool = True
    last_fired_at: datetime | None = None
    last_status: str | None = None
    created_at: datetime


class HookFireResult(BaseModel):
    ok: bool = True
    batch_id: int | None = None
    run_id: int | None = None


class TimelineRow(BaseModel):
    key: str
    label: str
    sublabel: str | None = None
    status: str
    start: datetime | None = None
    end: datetime | None = None
    records: int = 0
    batch_id: int | None = None
    shard_id: int | None = None


class TimelineOut(BaseModel):
    batch_id: int | None = None
    run_id: int | None = None
    start: datetime | None = None
    end: datetime | None = None
    rows: list[TimelineRow] = Field(default_factory=list)


class AttemptOut(BaseModel):
    id: int
    attempt_no: int
    worker_id: str | None = None
    status: str
    records: int = 0
    error_trace: str | None = None
    log_uri: str | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None


class TablePreview(BaseModel):
    table: str
    columns: list[str] = Field(default_factory=list)
    rows: list[dict[str, Any]] = Field(default_factory=list)
    total: int | None = None


# --------------------------------------------------------------------------- Worker 协议


class WorkerRegister(BaseModel):
    id: str | None = Field(default=None, max_length=64)
    hostname: str = ""
    platform: str = ""
    tags: list[str] = Field(default_factory=list)
    slots: int = Field(default=1, ge=1, le=64)


class WorkerOut(BaseModel):
    id: str
    hostname: str = ""
    platform: str = ""
    tags: list[str] = Field(default_factory=list)
    slots: int = 1
    active_shards: int = 0
    online: bool = False
    last_seen_at: datetime | None = None


class WorkerHeartbeat(BaseModel):
    worker_id: str
    active_shards: int = 0


class ClaimRequest(BaseModel):
    worker_id: str
    tags: list[str] = Field(default_factory=list)
    slots: int = Field(default=1, ge=1, le=64)


class ShardJob(BaseModel):
    shard_id: int
    attempt: int
    batch_id: int
    task_id: int
    package: dict[str, Any]
    params: dict[str, Any]
    checkpoint: dict[str, Any] = Field(default_factory=dict)
    sink: dict[str, Any]
    limits: dict[str, Any] = Field(default_factory=dict)
    timeout_s: int = 3600
    retry: dict[str, Any] = Field(default_factory=dict)
    input: dict[str, Any] | None = None


class ClaimResponse(BaseModel):
    shards: list[ShardJob] = Field(default_factory=list)


class ShardHeartbeatRequest(BaseModel):
    worker_id: str


class ProgressRequest(BaseModel):
    worker_id: str
    done: int = 0
    total: int | None = None
    checkpoint: dict[str, Any] | None = None


class ProgressResponse(BaseModel):
    cancel: bool = False
    reason: str | None = None


class FinishRequest(BaseModel):
    worker_id: str
    status: Literal["success", "failed", "cancelled"]
    attempt: int | None = Field(default=None, description="发起上报的分片尝试编号，用于拒绝过期 Worker 的迟到上报")
    records: int = 0
    error_type: str | None = None
    error_message: str | None = None
    traceback: str | None = None
    log_text: str | None = Field(default=None, description="日志文本，超长部分截断保留尾部")
    checkpoint: dict[str, Any] | None = None
    schema_def: dict[str, Any] | None = None
    log_tail: str | None = None

    @field_validator("log_text")
    @classmethod
    def _clamp_log_text(cls, value: str | None) -> str | None:
        """超长日志截断保留尾部，直接拒绝会 422 导致结果丢失。"""
        if value is not None and len(value) > 2_000_000:
            return value[-2_000_000:]
        return value


class WorkflowNode(BaseModel):
    id: str = Field(min_length=1, max_length=64)
    task_id: int
    alias: str | None = None
    depends_on: list[str] = Field(default_factory=list)
    on_error: list[str] = Field(default_factory=list)
    when: str | None = Field(default=None, max_length=200)
    foreach: list[Any] | None = None
    foreach_param: str | None = Field(default=None, max_length=64)
    params_override: dict[str, Any] = Field(default_factory=dict)


class WorkflowDag(BaseModel):
    nodes: list[WorkflowNode] = Field(default_factory=list)


class WorkflowCreate(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    group_id: int | None = None
    description: str | None = None
    dag: WorkflowDag = Field(default_factory=WorkflowDag)
    timeout_s: int = Field(default=0, ge=0, le=86400)
    enabled: bool = True


class WorkflowUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=100)
    group_id: int | None = None
    description: str | None = None
    dag: WorkflowDag | None = None
    timeout_s: int | None = Field(default=None, ge=0, le=86400)
    enabled: bool | None = None


class WorkflowOut(BaseModel):
    id: int
    name: str
    group_id: int | None = None
    description: str | None = None
    dag: dict[str, Any] = Field(default_factory=dict)
    timeout_s: int = 0
    enabled: bool = True
    node_count: int = 0
    created_at: datetime
    updated_at: datetime


class WorkflowRunOut(BaseModel):
    id: int
    workflow_id: int
    workflow_name: str | None = None
    status: str
    trigger_kind: str
    stats: dict[str, Any] = Field(default_factory=dict)
    error: str | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    created_at: datetime


class WorkflowNodeRun(BaseModel):
    id: str
    task_id: int
    task_name: str | None = None
    alias: str | None = None
    status: str = "pending"
    on_error: list[str] = Field(default_factory=list)
    outputs: dict[str, Any] = Field(default_factory=dict)
    batch_id: int | None = None
    attempts: int = 0
    records: int = 0
    error: str | None = None
    started_at: str | None = None
    finished_at: str | None = None
    depends_on: list[str] = Field(default_factory=list)


class WorkflowRunDetail(WorkflowRunOut):
    nodes: list[WorkflowNodeRun] = Field(default_factory=list)


class ScheduleCreate(BaseModel):
    task_id: int | None = None
    workflow_id: int | None = None
    kind: Literal["cron", "interval", "once"]
    expr: str = Field(min_length=1, max_length=128, description="cron 表达式 / 间隔秒数 / ISO 时间")
    enabled: bool = True
    skip_if_running: bool = True


class ScheduleUpdate(BaseModel):
    kind: Literal["cron", "interval", "once"] | None = None
    expr: str | None = Field(default=None, min_length=1, max_length=128)
    enabled: bool | None = None
    skip_if_running: bool | None = None


class ScheduleOut(BaseModel):
    id: int
    task_id: int | None = None
    workflow_id: int | None = None
    target_name: str | None = None
    kind: str
    expr: str
    enabled: bool = True
    skip_if_running: bool = True
    next_run_at: datetime | None = None
    last_run_at: datetime | None = None
    last_batch_id: int | None = None
    last_status: str | None = None
    created_at: datetime


class ExportRequest(BaseModel):
    format: Literal["csv", "xlsx", "jsonl", "parquet"] = "csv"
    batch_id: int | None = None
    limit: int | None = Field(default=None, ge=1, le=2000000)
    wait: bool = True


class ExportOut(BaseModel):
    file_uri: str
    download_url: str
    format: str
    rows: int
    file_size: int


class ExportJobOut(BaseModel):
    id: int
    batch_id: int
    format: str
    status: str
    rows: int = 0
    file_uri: str | None = None
    download_url: str | None = None
    error: str | None = None
    created_at: datetime
    finished_at: datetime | None = None


class StreamEvent(BaseModel):
    type: str
    batch_id: int | None = None
    shard_id: int | None = None
    data: dict[str, Any] = Field(default_factory=dict)


class LoginRequest(BaseModel):
    username: str
    password: str


class LoginResponse(BaseModel):
    token: str
    username: str
    role: str
    expires_at: datetime


class UserCreate(BaseModel):
    username: str = Field(min_length=2, max_length=64)
    password: str = Field(min_length=6, max_length=128)
    role: Literal["admin", "operator", "viewer"] = "operator"


class UserUpdate(BaseModel):
    password: str | None = Field(default=None, min_length=6, max_length=128)
    role: Literal["admin", "operator", "viewer"] | None = None
    enabled: bool | None = None


class UserOut(BaseModel):
    id: int
    username: str
    role: str
    enabled: bool
    last_login_at: datetime | None = None
    created_at: datetime


class AuditOut(BaseModel):
    id: int
    actor: str
    role: str
    method: str
    path: str
    status_code: int
    ip: str | None = None
    created_at: datetime


class NotificationOut(BaseModel):
    id: int
    level: str
    kind: str
    title: str
    message: str
    batch_id: int | None = None
    workflow_run_id: int | None = None
    channel: str
    delivered: bool = False
    error: str | None = None
    created_at: datetime


class DatasetOut(BaseModel):
    id: int
    data_source_id: int
    task_id: int | None = None
    table_name: str
    schema_def: dict[str, Any] = Field(default_factory=dict)
    schema_version: int = 1
    record_count: int = 0
    updated_at: datetime
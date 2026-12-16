"""批次编排、分片派发、重试与断点。"""

from __future__ import annotations

import hmac
from datetime import datetime, timedelta
from typing import Any

from collector_core.datasource import build_connection_url
from sqlalchemy import func, or_, select, update
from sqlalchemy.orm import Session

from ..config import settings
from ..models import (
    Batch,
    DataSource,
    Dataset,
    Shard,
    ShardAttempt,
    Task,
    TaskPackage,
    Worker,
    utcnow,
)
from ..security import decrypt_secret, sign_checksum
from .progress import publish_batch_status, publish_progress, publish_shard_status
from .ready_queue import enqueue_shards, pop_shards
from .splitting import split_truncated_shard

DEFAULT_RETRY: dict[str, Any] = {
    "max_attempts": 5,
    "backoff": "exponential",
    "base_s": 30,
    "max_s": 1800,
}

SUCCESS, FAILED, CANCELLED = "success", "failed", "cancelled"
TERMINAL_STATUSES = {"success", "partial", "failed", "cancelled"}
ACTIVE_STATUSES = {"pending", "running", "retry_wait", "splitting"}


class ExecutionError(RuntimeError):
    pass


def assert_package_approved(package: TaskPackage | None) -> None:
    """RBAC 开启时复核任务包状态与签名（历史已审批无签名的包保持兼容）。

    api/tasks、api/batches、services/trial 与执行链路共用，防止使用未审批
    或审批后被篡改的任务包创建/更新任务、试运行或创建批次。
    """
    if not settings.rbac_enabled or package is None:
        return
    if package.status != "approved":
        raise ExecutionError(
            f"任务包 {package.name} v{package.version} 尚未审批（当前 {package.status}）"
        )
    if package.signature and not hmac.compare_digest(
        sign_checksum(package.checksum), package.signature
    ):
        raise ExecutionError(
            f"任务包 {package.name} v{package.version} 校验签名不匹配，可能已被篡改"
        )


# --------------------------------------------------------------------------- 批次


def create_batch(
    db: Session,
    task: Task,
    *,
    trigger_kind: str = "manual",
    params_override: dict[str, Any] | None = None,
    workflow_run_id: int | None = None,
    input_spec: dict[str, Any] | None = None,
    replay_of_id: int | None = None,
    backfill_id: int | None = None,
) -> Batch:
    if task.data_source_id is None:
        raise ExecutionError("任务尚未配置存储数据源")
    if not task.enabled:
        raise ExecutionError("任务已停用")

    params = dict(task.params or {})
    if params_override:
        params.update(params_override)

    package = task.package
    assert_package_approved(package)
    is_transform = package is not None and package.type == "transform"

    batch = Batch(
        task_id=task.id,
        workflow_run_id=workflow_run_id,
        replay_of_id=replay_of_id,
        backfill_id=backfill_id,
        trigger_kind=trigger_kind,
        status="running" if is_transform else "splitting",
        params_snapshot=params,
        input_spec=input_spec or {},
        total_shards=0,
        split_info={},
    )
    db.add(batch)
    db.flush()

    transform_shard_id = None
    if is_transform:
        # 转换任务不做条件拆分：一个批次就是一个分片，输入来自上游批次
        shard = Shard(batch_id=batch.id, condition=params, status="pending")
        db.add(shard)
        batch.total_shards = 1
        batch.started_at = utcnow()
        batch.split_info = {"mode": "transform"}
        db.flush()
        transform_shard_id = shard.id

    db.commit()
    db.refresh(batch)
    if transform_shard_id is not None:
        enqueue_shards([transform_shard_id])
    publish_batch_status(batch.id, batch.status)
    return batch


def replay_batch(db: Session, batch: Batch) -> Batch:
    """按批次原始参数重新创建批次；转换任务复用原来的上游批次作为输入。"""
    if batch.status not in TERMINAL_STATUSES:
        raise ExecutionError(f"批次当前状态为 {batch.status}，只有已结束的批次可以回放")
    task = db.get(Task, batch.task_id)
    if task is None:
        raise ExecutionError("任务不存在")
    return create_batch(
        db,
        task,
        trigger_kind="replay",
        params_override=dict(batch.params_snapshot or {}),
        input_spec=dict(batch.input_spec or {}) or None,
        replay_of_id=batch.id,
    )


def pause_batch(db: Session, batch: Batch) -> Batch:
    if batch.status not in ("running", "pending"):
        raise ExecutionError(f"批次当前状态为 {batch.status}，无法暂停")
    batch.status = "paused"
    db.commit()
    return batch


def resume_batch(db: Session, batch: Batch) -> Batch:
    if batch.status != "paused":
        raise ExecutionError(f"批次当前状态为 {batch.status}，无法恢复")
    running = db.scalar(
        select(func.count()).select_from(Shard).where(
            Shard.batch_id == batch.id, Shard.status == "running"
        )
    )
    if running:
        raise ExecutionError("分片正在停止，请稍候再恢复")
    batch.status = "running"
    batch.finished_at = None
    recompute_batch(db, batch)
    pending_ids = [
        shard_id
        for shard_id in db.scalars(
            select(Shard.id).where(Shard.batch_id == batch.id, Shard.status == "pending")
        ).all()
    ]
    db.commit()
    if pending_ids:
        enqueue_shards(pending_ids)
    return batch


def cancel_batch(db: Session, batch: Batch) -> Batch:
    if batch.status in ("success", "failed", "partial", "cancelled"):
        raise ExecutionError(f"批次已结束（{batch.status}）")
    batch.status = "cancelled"
    now = utcnow()
    for shard in db.scalars(select(Shard).where(Shard.batch_id == batch.id)).all():
        if shard.status in ("pending", "retry_wait"):
            shard.status = CANCELLED
            shard.finished_at = now
    recompute_batch(db, batch)
    batch.finished_at = utcnow()
    db.commit()
    return batch


def retry_failed_shards(db: Session, batch: Batch) -> Batch:
    if batch.status in ("splitting", "paused"):
        raise ExecutionError(f"批次当前状态为 {batch.status}，无法重跑失败分片")
    failed = db.scalars(
        select(Shard).where(Shard.batch_id == batch.id, Shard.status.in_((FAILED, CANCELLED)))
    ).all()
    if not failed:
        raise ExecutionError("没有失败的分片可重跑")
    retry_ids: list[int] = []
    for shard in failed:
        shard.status = "pending"
        shard.attempt = 0
        shard.next_retry_at = None
        shard.error_message = None
        shard.finished_at = None
        retry_ids.append(shard.id)
    batch.status = "running"
    batch.finished_at = None
    batch.error = None
    recompute_batch(db, batch)
    db.commit()
    if retry_ids:
        enqueue_shards(retry_ids)
    return batch


def recompute_batch(db: Session, batch: Batch) -> None:
    db.flush()  # 让刚新增/修改的分片进入本事务可见范围
    shards = db.scalars(select(Shard).where(Shard.batch_id == batch.id)).all()
    # status == "split" 的父分片已由子分片接管，不计入进度统计
    live = [s for s in shards if s.status != "split"]
    batch.total_shards = len(live)
    batch.done_shards = sum(1 for s in live if s.status == SUCCESS)
    batch.failed_shards = sum(1 for s in live if s.status == FAILED)
    batch.record_count = sum(s.record_count or 0 for s in live)

    if batch.status in ("paused", "cancelled"):
        return
    if not shards:
        return

    if any(s.status in ACTIVE_STATUSES for s in shards):
        if batch.status in ("pending", "paused"):
            batch.status = "running"
        return

    if batch.failed_shards:
        first_error = next(
            (shard.error_message for shard in shards if shard.status == FAILED and shard.error_message),
            None,
        )
        if first_error:
            batch.error = first_error
    if batch.failed_shards and batch.done_shards:
        batch.status = "partial"
    elif batch.failed_shards:
        batch.status = "failed"
    elif all(s.status == CANCELLED for s in shards):
        batch.status = "cancelled"
    else:
        batch.status = "success"
    batch.finished_at = utcnow()


def next_retry_delay(policy: dict[str, Any] | None, attempt: int) -> int:
    policy = {**DEFAULT_RETRY, **(policy or {})}
    base = int(policy.get("base_s", 30))
    max_s = int(policy.get("max_s", 1800))
    if policy.get("backoff") == "fixed":
        delay = base
    else:
        delay = base * (2 ** max(0, attempt - 1))
    return max(1, min(delay, max_s))


# --------------------------------------------------------------------------- 看门狗与重试扫描


def housekeeping(db: Session) -> None:
    """回收心跳超时的分片，并把到期的重试分片重新排队。"""
    from .alerts import notify_batch

    now = utcnow()
    cutoff = now - timedelta(seconds=settings.worker_stale_seconds)

    requeued_ids: list[int] = []
    touched_batches: set[int] = set()
    stale = db.scalars(
        select(Shard).where(
            Shard.status == "running",
            or_(Shard.heartbeat_at.is_(None), Shard.heartbeat_at < cutoff),
        )
    ).all()
    for shard in stale:
        batch = db.get(Batch, shard.batch_id)
        if batch is not None:
            touched_batches.add(batch.id)
        task = db.get(Task, batch.task_id) if batch is not None else None
        policy = {**DEFAULT_RETRY, **((task.retry_policy if task else None) or {})}
        max_attempts = int(policy.get("max_attempts", 5))
        attempt = db.scalar(
            select(ShardAttempt)
            .where(ShardAttempt.shard_id == shard.id, ShardAttempt.status == "running")
            .order_by(ShardAttempt.id.desc())
        )
        if attempt is not None:
            attempt.status = "failed"
            attempt.error_trace = "worker heartbeat timeout"
            attempt.finished_at = now
        if shard.attempt >= max_attempts:
            # 已达重试上限：直接失败，不再回收重试
            shard.status = FAILED
            shard.finished_at = now
            shard.error_message = "Worker 心跳超时，且已达到最大重试次数"
        else:
            shard.status = "pending"
            shard.worker_id = None
            shard.error_message = "Worker 心跳超时，分片已回收"
            requeued_ids.append(shard.id)
        if batch is not None:
            recompute_batch(db, batch)

    due = db.scalars(
        select(Shard).where(Shard.status == "retry_wait", Shard.next_retry_at <= now)
    ).all()
    for shard in due:
        shard.status = "pending"
        shard.next_retry_at = None
        requeued_ids.append(shard.id)

    # 已取消批次下残留的待执行分片统一置为取消
    db.execute(
        update(Shard)
        .where(
            Shard.status.in_(("pending", "retry_wait")),
            Shard.batch_id.in_(select(Batch.id).where(Batch.status == "cancelled")),
        )
        .values(status=CANCELLED, finished_at=now)
    )

    stale_splits = db.scalars(
        select(Batch).where(
            Batch.status == "splitting",
            Batch.updated_at < now - timedelta(seconds=settings.split_stale_seconds),
        )
    ).all()
    for batch in stale_splits:
        batch.status = "failed"
        batch.error = "拆分超时，请重新运行任务"
        batch.finished_at = now
        touched_batches.add(batch.id)

    if stale or due or stale_splits:
        db.commit()
    if requeued_ids:
        enqueue_shards(requeued_ids)

    for batch_id in touched_batches:
        batch = db.get(Batch, batch_id)
        if batch is not None and batch.status in TERMINAL_STATUSES:
            try:
                notify_batch(db, batch)
            except Exception:  # noqa: BLE001 - 告警失败不影响回收
                pass
            # 工作流批次进入终态后推进下游节点（失败批次同样要推进/联动失败）
            if batch.workflow_run_id is not None:
                try:
                    from .workflow import on_batch_terminal

                    on_batch_terminal(db, batch.id)
                except Exception:  # noqa: BLE001 - 工作流推进失败不影响回收
                    pass


# --------------------------------------------------------------------------- 派发


def _running_counts(db: Session) -> dict[int, int]:
    rows = db.execute(
        select(Batch.task_id, func.count(Shard.id))
        .join(Batch, Shard.batch_id == Batch.id)
        .where(Shard.status == "running")
        .group_by(Batch.task_id)
    ).all()
    return {task_id: count for task_id, count in rows}


def claim_shards(db: Session, worker: Worker, slots: int) -> list[dict[str, Any]]:
    housekeeping(db)

    running = _running_counts(db)
    limit = max(20, slots * 10)
    base_query = (
        select(Shard, Batch, Task, TaskPackage)
        .join(Batch, Shard.batch_id == Batch.id)
        .join(Task, Batch.task_id == Task.id)
        .join(TaskPackage, Task.package_id == TaskPackage.id)
        .where(Shard.status == "pending", Batch.status == "running", Task.enabled.is_(True))
    )

    rows: list[Any] = []
    queued_ids = pop_shards(limit)
    if queued_ids:
        rows.extend(db.execute(base_query.where(Shard.id.in_(queued_ids))).all())
    if len(rows) < limit:
        rows.extend(db.execute(base_query.order_by(Shard.id).limit(limit)).all())

    candidates = []
    seen_ids: set[int] = set()
    for row in rows:
        shard = row[0]
        if shard.id in seen_ids:
            continue
        seen_ids.add(shard.id)
        candidates.append(row)

    worker_tags = set(worker.tags or [])
    jobs: list[dict[str, Any]] = []
    claimed_ids: set[int] = set()
    for shard, batch, task, package in candidates:
        if len(jobs) >= slots:
            break
        if running.get(task.id, 0) >= max(1, task.concurrency):
            continue
        required_tags = set((package.manifest or {}).get("worker_tags") or [])
        if required_tags and not required_tags <= worker_tags:
            continue

        result = db.execute(
            update(Shard)
            .where(Shard.id == shard.id, Shard.status == "pending")
            .values(
                status="running",
                worker_id=worker.id,
                attempt=Shard.attempt + 1,
                started_at=utcnow(),
                heartbeat_at=utcnow(),
                error_message=None,
            )
        )
        if result.rowcount != 1:
            continue

        db.refresh(shard)
        claimed_ids.add(shard.id)
        running[task.id] = running.get(task.id, 0) + 1
        db.add(
            ShardAttempt(
                shard_id=shard.id,
                attempt_no=shard.attempt,
                worker_id=worker.id,
                status="running",
                started_at=utcnow(),
            )
        )
        jobs.append(_build_job(db, shard, batch, task, package))

    db.commit()
    # 从队列弹出但未被领取的分片重新推回，避免丢队列项；只重推本次候选中
    # 仍然有效待执行的 ID，无效分片（已删除/已终态/批次非 running）不再回队
    valid_ids = {shard.id for shard, batch, task, _package in candidates}
    requeue = [
        sid
        for sid in queued_ids
        if sid not in claimed_ids and sid in valid_ids
    ]
    if requeue:
        enqueue_shards(requeue)
    return jobs


def _build_job(
    db: Session,
    shard: Shard,
    batch: Batch,
    task: Task,
    package: TaskPackage,
) -> dict[str, Any]:
    data_source = db.get(DataSource, task.data_source_id) if task.data_source_id else None
    if data_source is None:
        raise ExecutionError("任务缺少数据源")

    secret = decrypt_secret(data_source.secret_encrypted)
    conn = data_source.conn_json or {}
    kind = data_source.kind
    url = build_connection_url(kind, conn, secret) if kind != "file" else ""

    manifest = package.manifest or {}
    primary_key = ((manifest.get("output") or {}).get("primary_key")) or []

    input_payload = None
    spec = batch.input_spec or {}
    if spec:
        source = db.get(DataSource, spec.get("data_source_id"))
        if source is None:
            raise ExecutionError("上游数据源不存在")
        source_url = ""
        if source.kind != "file":
            source_url = build_connection_url(
                source.kind,
                source.conn_json or {},
                decrypt_secret(source.secret_encrypted),
            )
        input_payload = {
            "kind": source.kind,
            "url": source_url,
            "directory": (source.conn_json or {}).get("path") if source.kind == "file" else None,
            "table": spec.get("table"),
            "batch_id": spec.get("batch_id"),
        }

    return {
        "shard_id": shard.id,
        "attempt": shard.attempt,
        "batch_id": batch.id,
        "task_id": task.id,
        "package": {
            "id": package.id,
            "name": package.name,
            "version": package.version,
            "checksum": package.checksum,
            "entry": package.entry,
            "manifest": manifest,
            "download_url": f"/api/packages/{package.id}/download",
        },
        "params": {**(task.params or {}), **(shard.condition or {})},
        "checkpoint": shard.checkpoint or {},
        "sink": {
            "kind": kind,
            "url": url,
            "directory": conn.get("path") if kind == "file" else None,
            "table": task.target_table or f"collector_{task.id}",
            "write_mode": task.write_mode,
            "primary_key": primary_key,
            "system_values": {"_batch_id": batch.id, "_shard_id": shard.id},
        },
        "limits": manifest.get("limits") or {},
        "timeout_s": task.timeout_s,
        "retry": {**DEFAULT_RETRY, **(task.retry_policy or {})},
        "input": input_payload,
    }


# --------------------------------------------------------------------------- 进度与完成


def record_progress(db: Session, shard: Shard, done: int, checkpoint: dict | None, total: int | None) -> bool:
    shard.heartbeat_at = utcnow()
    if done >= 0:
        attempt = db.scalar(
            select(ShardAttempt)
            .where(ShardAttempt.shard_id == shard.id, ShardAttempt.status == "running")
            .order_by(ShardAttempt.id.desc())
        )
        previous = (attempt.records or 0) if attempt else 0
        delta = done - previous
        if delta > 0:
            # 分片可能跨多次尝试续跑，记录数按增量累加
            shard.record_count = (shard.record_count or 0) + delta
        if attempt is not None:
            attempt.records = done
        publish_progress(shard.batch_id, shard.id, shard.record_count, total, checkpoint)
    if checkpoint is not None:
        shard.checkpoint = checkpoint
    if total is not None:
        shard.estimated_count = total

    batch = db.get(Batch, shard.batch_id)
    if batch is not None:
        batch.record_count = db.scalar(
            select(func.coalesce(func.sum(Shard.record_count), 0)).where(Shard.batch_id == batch.id)
        ) or 0
    db.commit()
    return bool(batch and batch.status in ("paused", "cancelled")) or shard.status == "cancelled"


def finish_shard(db: Session, shard: Shard, payload: Any) -> bool:
    """落地分片结果。payload.attempt 与当前 running 尝试不匹配时忽略并返回 False。"""
    now = utcnow()
    if shard.status != "running":
        return False
    batch = db.get(Batch, shard.batch_id)
    previous_status = batch.status if batch is not None else None
    task = db.get(Task, batch.task_id) if batch else None

    last_attempt = db.scalar(
        select(ShardAttempt)
        .where(ShardAttempt.shard_id == shard.id, ShardAttempt.status == "running")
        .order_by(ShardAttempt.id.desc())
    )
    # attempt 匹配校验：旧 Worker 的迟到上报不得覆盖新尝试的结果
    requested_attempt = getattr(payload, "attempt", None)
    if (
        requested_attempt is not None
        and last_attempt is not None
        and requested_attempt != last_attempt.attempt_no
    ):
        return False
    previous_records = (last_attempt.records or 0) if last_attempt is not None else 0
    if last_attempt is not None:
        last_attempt.status = payload.status
        last_attempt.records = payload.records or 0
        last_attempt.error_trace = payload.traceback or payload.error_message
        last_attempt.finished_at = now

    shard.heartbeat_at = now
    shard.worker_id = None
    if payload.checkpoint is not None:
        shard.checkpoint = payload.checkpoint
    if payload.records and payload.records > previous_records:
        shard.record_count = (shard.record_count or 0) + (payload.records - previous_records)

    if payload.schema_def:
        _upsert_dataset(db, shard, task, payload.schema_def, payload.records or 0)

    if payload.status == "failed" and payload.error_type == "truncated":
        package = task.package if task is not None else None
        child_ids = (
            split_truncated_shard(db, shard, task, package, batch)
            if batch is not None
            else []
        )
        if child_ids:
            recompute_batch(db, batch)
            db.commit()
            # 提交后再入队，避免 Worker 读到未提交的子分片
            enqueue_shards(child_ids)
            return True
        shard.status = FAILED
        shard.finished_at = now
        shard.error_message = "结果超过单查询上限，且没有可继续拆分的维度"
        if batch is not None:
            recompute_batch(db, batch)
        db.commit()
        if batch is not None and batch.status in TERMINAL_STATUSES:
            from .alerts import notify_batch

            notify_batch(db, batch)
        return True

    if payload.status == "success":
        shard.status = SUCCESS
        shard.finished_at = now
        shard.error_message = None
        publish_shard_status(shard.batch_id, shard.id, "success", records=shard.record_count)
    elif payload.status == "cancelled":
        if batch is not None and batch.status == "cancelled":
            shard.status = CANCELLED
            shard.finished_at = now
        else:
            # 暂停，或取消与恢复发生竞态：保留断点并重新排队，不消耗尝试次数
            shard.status = "pending"
            shard.attempt = max(0, shard.attempt - 1)
            shard.error_message = None
    else:
        if batch is not None and batch.status == "cancelled":
            shard.status = CANCELLED
            shard.finished_at = now
            shard.error_message = payload.error_message
        elif batch is not None and batch.status == "paused":
            # 暂停期间失败：回到待执行，恢复后从断点继续
            shard.status = "pending"
            shard.attempt = max(0, shard.attempt - 1)
            shard.error_message = None
            shard.next_retry_at = None
        else:
            policy = {**DEFAULT_RETRY, **((task.retry_policy if task else None) or {})}
            max_attempts = int(policy.get("max_attempts", 5))
            shard.error_message = payload.error_message or "执行失败"
            retryable = payload.error_type != "fatal"
            if retryable and shard.attempt < max_attempts:
                shard.status = "retry_wait"
                shard.next_retry_at = now + timedelta(
                    seconds=next_retry_delay(policy, shard.attempt)
                )
            else:
                shard.status = FAILED
                shard.finished_at = now

    if batch is not None:
        recompute_batch(db, batch)
    db.commit()
    if batch is not None:
        publish_batch_status(batch.id, batch.status, record_count=batch.record_count)
        if previous_status not in TERMINAL_STATUSES and batch.status in TERMINAL_STATUSES:
            from .alerts import notify_batch

            notify_batch(db, batch)
    return True


def _upsert_dataset(
    db: Session,
    shard: Shard,
    task: Task | None,
    schema_def: dict[str, Any],
    records: int,
) -> None:
    from sqlalchemy.exc import IntegrityError

    if task is None or task.data_source_id is None:
        return
    table = task.target_table or f"collector_{task.id}"
    dataset = db.scalar(
        select(Dataset).where(
            Dataset.data_source_id == task.data_source_id,
            Dataset.table_name == table,
        )
    )
    if dataset is None:
        dataset = Dataset(
            data_source_id=task.data_source_id,
            task_id=task.id,
            table_name=table,
            schema_def=schema_def,
            schema_version=1,
            record_count=0,
        )
        db.add(dataset)
        try:
            # savepoint 内 flush：并发插入同一数据集时自动回滚 savepoint
            # 并重查改为更新已有行（外部事务不受影响）
            with db.begin_nested():
                db.flush()
        except IntegrityError:
            # 并发写入同一数据集：savepoint 回滚后改为更新已有行
            dataset = db.scalar(
                select(Dataset).where(
                    Dataset.data_source_id == task.data_source_id,
                    Dataset.table_name == table,
                )
            )
            if dataset is None:
                return
    previous = dataset.schema_def or {}
    previous_columns = {c.get("name") for c in previous.get("columns", [])}
    incoming_columns = {c.get("name") for c in schema_def.get("columns", [])}
    if not incoming_columns <= previous_columns:
        dataset.schema_def = schema_def
        dataset.schema_version = (dataset.schema_version or 1) + 1
    dataset.record_count = (dataset.record_count or 0) + records
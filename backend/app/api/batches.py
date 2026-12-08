"""批次与分片：查询、暂停/恢复/取消、重跑失败分片与数据预览。"""

from __future__ import annotations

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, Request, status
from fastapi.responses import PlainTextResponse
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from ..db import SessionLocal, get_db
from ..models import Batch, DataSource, Shard, ShardAttempt, Task
from ..schemas import (
    AttemptOut,
    BatchDetail,
    BatchList,
    BatchOut,
    ShardOut,
    TablePreview,
    TimelineOut,
    TimelineRow,
)
from ..services.execution import (
    ExecutionError,
    cancel_batch,
    pause_batch,
    replay_batch,
    resume_batch,
    retry_failed_shards,
)
from ..services.splitting import split_batch_task
from ..services.preview import preview_table
from ..services.serialize import attempt_out, batch_out, shard_out
from ..services.workflow import on_batch_terminal
from ..storage import Storage, get_storage_dep, key_from_uri

router = APIRouter(prefix="/batches", tags=["批次"])


def _get_batch(db: Session, batch_id: int) -> Batch:
    batch = db.get(Batch, batch_id)
    if batch is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"批次 {batch_id} 不存在")
    return batch


@router.get("", response_model=BatchList)
def list_batches(
    task_id: int | None = None,
    batch_status: str | None = Query(default=None, alias="status"),
    limit: int = Query(default=20, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db),
) -> BatchList:
    stmt = select(Batch, Task.name).join(Task, Batch.task_id == Task.id)
    if task_id is not None:
        stmt = stmt.where(Batch.task_id == task_id)
    if batch_status:
        stmt = stmt.where(Batch.status == batch_status)

    total = db.scalar(select(func.count()).select_from(stmt.subquery())) or 0
    rows = db.execute(
        stmt.order_by(Batch.created_at.desc(), Batch.id.desc()).limit(limit).offset(offset)
    ).all()
    return BatchList(total=total, items=[batch_out(batch, name) for batch, name in rows])


@router.get("/{batch_id}", response_model=BatchDetail)
def get_batch(batch_id: int, db: Session = Depends(get_db)) -> BatchDetail:
    batch = _get_batch(db, batch_id)
    shards = db.scalars(select(Shard).where(Shard.batch_id == batch_id).order_by(Shard.id)).all()
    payload = batch_out(batch, batch.task.name).model_dump()
    payload["shards"] = [shard_out(shard).model_dump() for shard in shards]
    return BatchDetail(**payload)


def _action(db: Session, batch_id: int, fn) -> BatchOut:
    batch = _get_batch(db, batch_id)
    try:
        fn(db, batch)
    except ExecutionError as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc
    db.refresh(batch)
    return batch_out(batch, batch.task.name)


@router.post("/{batch_id}/pause", response_model=BatchOut)
def pause(batch_id: int, db: Session = Depends(get_db)) -> BatchOut:
    return _action(db, batch_id, pause_batch)


@router.post("/{batch_id}/resume", response_model=BatchOut)
def resume(batch_id: int, db: Session = Depends(get_db)) -> BatchOut:
    return _action(db, batch_id, resume_batch)


@router.post("/{batch_id}/cancel", response_model=BatchOut)
def cancel(
    batch_id: int,
    request: Request,
    db: Session = Depends(get_db),
    storage: Storage = Depends(get_storage_dep),
) -> BatchOut:
    batch = _get_batch(db, batch_id)
    workflow_run_id = batch.workflow_run_id
    result = _action(db, batch_id, cancel_batch)
    if workflow_run_id is not None:
        factory = getattr(request.app.state, "session_factory", SessionLocal)
        on_batch_terminal(db, batch_id, storage, factory)
    return result


@router.post("/{batch_id}/retry-failed", response_model=BatchOut)
def retry_failed(batch_id: int, db: Session = Depends(get_db)) -> BatchOut:
    return _action(db, batch_id, retry_failed_shards)


@router.post("/{batch_id}/replay", response_model=BatchOut, status_code=status.HTTP_201_CREATED)
def replay(
    batch_id: int,
    background_tasks: BackgroundTasks,
    request: Request,
    db: Session = Depends(get_db),
    storage: Storage = Depends(get_storage_dep),
) -> BatchOut:
    batch = _get_batch(db, batch_id)
    try:
        new_batch = replay_batch(db, batch)
    except ExecutionError as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc

    if new_batch.status == "splitting":
        factory = getattr(request.app.state, "session_factory", SessionLocal)
        background_tasks.add_task(split_batch_task, new_batch.id, storage, factory)
    return batch_out(new_batch, new_batch.task.name)


@router.get("/{batch_id}/timeline", response_model=TimelineOut)
def batch_timeline(batch_id: int, db: Session = Depends(get_db)) -> TimelineOut:
    batch = _get_batch(db, batch_id)
    rows = db.execute(
        select(ShardAttempt, Shard)
        .join(Shard, ShardAttempt.shard_id == Shard.id)
        .where(Shard.batch_id == batch_id)
        .order_by(ShardAttempt.started_at, ShardAttempt.id)
    ).all()
    return TimelineOut(
        batch_id=batch.id,
        start=batch.started_at,
        end=batch.finished_at,
        rows=[
            TimelineRow(
                key=f"shard-{shard.id}-attempt-{attempt.attempt_no}",
                label=f"分片 {shard.id} · 第 {attempt.attempt_no} 次",
                sublabel=attempt.worker_id,
                status=attempt.status,
                start=attempt.started_at,
                end=attempt.finished_at,
                records=attempt.records,
                batch_id=batch.id,
                shard_id=shard.id,
            )
            for attempt, shard in rows
        ],
    )


@router.get("/{batch_id}/preview", response_model=TablePreview)
def preview_batch(
    batch_id: int,
    limit: int = Query(default=50, ge=1, le=500),
    db: Session = Depends(get_db),
) -> TablePreview:
    batch = _get_batch(db, batch_id)
    task = db.get(Task, batch.task_id)
    if task is None or task.data_source_id is None:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "任务未配置数据源")
    data_source = db.get(DataSource, task.data_source_id)
    if data_source is None:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "数据源不存在")
    data = preview_table(
        data_source,
        task.target_table or f"collector_{task.id}",
        batch_id=batch.id,
        limit=limit,
    )
    return TablePreview(**data)


@router.get("/attempts/{attempt_id}/log", response_class=PlainTextResponse)
def attempt_log(
    attempt_id: int,
    db: Session = Depends(get_db),
    storage: Storage = Depends(get_storage_dep),
) -> PlainTextResponse:
    attempt = db.get(ShardAttempt, attempt_id)
    if attempt is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"尝试记录 {attempt_id} 不存在")
    if not attempt.log_uri:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "该次尝试没有保存完整日志")
    handle = storage.open(key_from_uri(attempt.log_uri))
    try:
        data = handle.read()
    finally:
        handle.close()
    return PlainTextResponse(data.decode("utf-8", errors="replace"))


@router.get("/shards/{shard_id}/attempts", response_model=list[AttemptOut])
def shard_attempts(shard_id: int, db: Session = Depends(get_db)) -> list[AttemptOut]:
    if db.get(Shard, shard_id) is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"分片 {shard_id} 不存在")
    attempts = db.scalars(
        select(ShardAttempt)
        .where(ShardAttempt.shard_id == shard_id)
        .order_by(ShardAttempt.id.desc())
    ).all()
    return [attempt_out(attempt) for attempt in attempts]
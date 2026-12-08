"""Worker 协议：注册、心跳、领取分片、上报进度与结果。"""

from __future__ import annotations

import tempfile
from pathlib import Path
from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, Request, status
from sqlalchemy import select
from sqlalchemy.orm import Session

from ..db import SessionLocal, get_db
from ..models import Batch, Shard, Worker, utcnow
from ..schemas import (
    ClaimRequest,
    ClaimResponse,
    FinishRequest,
    ProgressRequest,
    ProgressResponse,
    ShardHeartbeatRequest,
    ShardJob,
    WorkerHeartbeat,
    WorkerOut,
    WorkerRegister,
)
from ..services.execution import claim_shards, finish_shard, record_progress
from ..services.serialize import worker_out
from ..services.workflow import on_batch_terminal
from ..storage import Storage, get_storage_dep

router = APIRouter(prefix="/workers", tags=["Worker"])


def _get_shard_for_worker(db: Session, shard_id: int, worker_id: str) -> Shard:
    shard = db.get(Shard, shard_id)
    if shard is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"分片 {shard_id} 不存在")
    if shard.worker_id != worker_id:
        raise HTTPException(status.HTTP_409_CONFLICT, "分片不属于该 Worker")
    return shard


@router.get("", response_model=list[WorkerOut])
def list_workers(db: Session = Depends(get_db)) -> list[WorkerOut]:
    workers = db.scalars(select(Worker).order_by(Worker.last_seen_at.desc())).all()
    return [worker_out(worker) for worker in workers]


@router.post("/register", response_model=WorkerOut)
def register(payload: WorkerRegister, db: Session = Depends(get_db)) -> WorkerOut:
    worker_id = payload.id or f"worker-{uuid4().hex[:8]}"
    worker = db.get(Worker, worker_id)
    if worker is None:
        worker = Worker(id=worker_id)
        db.add(worker)
    worker.hostname = payload.hostname
    worker.platform = payload.platform
    worker.tags = payload.tags
    worker.slots = payload.slots
    worker.last_seen_at = utcnow()
    db.commit()
    db.refresh(worker)
    return worker_out(worker)


@router.post("/heartbeat", response_model=WorkerOut)
def heartbeat(payload: WorkerHeartbeat, db: Session = Depends(get_db)) -> WorkerOut:
    worker = db.get(Worker, payload.worker_id)
    if worker is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Worker 未注册")
    worker.last_seen_at = utcnow()
    worker.active_shards = payload.active_shards
    db.commit()
    db.refresh(worker)
    return worker_out(worker)


@router.post("/claim", response_model=ClaimResponse)
def claim(payload: ClaimRequest, db: Session = Depends(get_db)) -> ClaimResponse:
    worker = db.get(Worker, payload.worker_id)
    if worker is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Worker 未注册")
    worker.last_seen_at = utcnow()
    worker.active_shards = 0
    jobs = claim_shards(db, worker, payload.slots)
    return ClaimResponse(shards=[ShardJob(**job) for job in jobs])


@router.post("/shards/{shard_id}/heartbeat", response_model=ProgressResponse)
def shard_heartbeat(
    shard_id: int, payload: ShardHeartbeatRequest, db: Session = Depends(get_db)
) -> ProgressResponse:
    """独立心跳：不携带进度，只续租分片，避免长请求期间被看门狗回收。"""
    shard = _get_shard_for_worker(db, shard_id, payload.worker_id)
    shard.heartbeat_at = utcnow()
    worker = db.get(Worker, payload.worker_id)
    if worker is not None:
        worker.last_seen_at = utcnow()
    db.commit()

    batch = shard.batch
    cancel = bool(
        shard.status == "cancelled"
        or (batch is not None and batch.status in ("paused", "cancelled"))
    )
    reason = f"批次状态：{batch.status}" if cancel and batch is not None else None
    return ProgressResponse(cancel=cancel, reason=reason)


@router.post("/shards/{shard_id}/progress", response_model=ProgressResponse)
def progress(shard_id: int, payload: ProgressRequest, db: Session = Depends(get_db)) -> ProgressResponse:
    shard = _get_shard_for_worker(db, shard_id, payload.worker_id)
    cancel = record_progress(db, shard, payload.done, payload.checkpoint, payload.total)
    reason = None
    if cancel:
        batch = shard.batch
        reason = f"批次状态：{batch.status}" if batch is not None else "分片已取消"
    return ProgressResponse(cancel=cancel, reason=reason)


@router.post("/shards/{shard_id}/finish")
def finish(
    shard_id: int,
    payload: FinishRequest,
    request: Request,
    db: Session = Depends(get_db),
    storage: Storage = Depends(get_storage_dep),
) -> dict[str, object]:
    shard = _get_shard_for_worker(db, shard_id, payload.worker_id)
    if shard.status != "running":
        return {"ok": True, "ignored": True, "status": shard.status}
    finish_shard(db, shard, payload)

    if payload.log_text:
        from sqlalchemy import select as _select

        from ..models import ShardAttempt

        attempt = db.scalar(
            _select(ShardAttempt)
            .where(ShardAttempt.shard_id == shard.id)
            .order_by(ShardAttempt.id.desc())
        )
        if attempt is not None:
            key = f"logs/shard-{shard.id}-attempt-{attempt.attempt_no}-{uuid4().hex[:8]}.log"
            with tempfile.NamedTemporaryFile(
                "w", suffix=".log", delete=False, encoding="utf-8", errors="replace"
            ) as handle:
                handle.write(payload.log_text)
                temp_path = Path(handle.name)
            try:
                attempt.log_uri = storage.save_file(temp_path, key)
            finally:
                temp_path.unlink(missing_ok=True)
            db.commit()

    batch = db.get(Batch, shard.batch_id)
    if batch is not None and batch.workflow_run_id is not None and batch.status in (
        "success",
        "partial",
        "failed",
        "cancelled",
    ):
        factory = getattr(request.app.state, "session_factory", SessionLocal)
        on_batch_terminal(db, batch.id, storage, factory)

    return {"ok": True, "status": shard.status}
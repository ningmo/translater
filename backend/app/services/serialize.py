"""ORM -> API 输出的统一转换。"""

from __future__ import annotations

from datetime import timedelta

from ..models import Batch, Shard, ShardAttempt, Worker, utcnow
from ..schemas import AttemptOut, BatchOut, ShardOut, WorkerOut

WORKER_ONLINE_SECONDS = 60


def batch_out(batch: Batch, task_name: str | None = None) -> BatchOut:
    return BatchOut(
        id=batch.id,
        task_id=batch.task_id,
        task_name=task_name,
        status=batch.status,
        trigger_kind=batch.trigger_kind,
        replay_of_id=batch.replay_of_id,
        backfill_id=batch.backfill_id,
        params_snapshot=batch.params_snapshot or {},
        total_shards=batch.total_shards,
        done_shards=batch.done_shards,
        failed_shards=batch.failed_shards,
        record_count=batch.record_count,
        split_info=batch.split_info or {},
        error=batch.error,
        started_at=batch.started_at,
        finished_at=batch.finished_at,
        created_at=batch.created_at,
    )


def shard_out(shard: Shard) -> ShardOut:
    return ShardOut(
        id=shard.id,
        batch_id=shard.batch_id,
        parent_shard_id=shard.parent_shard_id,
        split_level=shard.split_level or 0,
        condition=shard.condition or {},
        status=shard.status,
        attempt=shard.attempt,
        estimated_count=shard.estimated_count,
        record_count=shard.record_count,
        worker_id=shard.worker_id,
        error_message=shard.error_message,
        checkpoint=shard.checkpoint or {},
        next_retry_at=shard.next_retry_at,
        started_at=shard.started_at,
        finished_at=shard.finished_at,
        updated_at=shard.updated_at,
    )


def attempt_out(attempt: ShardAttempt) -> AttemptOut:
    return AttemptOut(
        id=attempt.id,
        attempt_no=attempt.attempt_no,
        worker_id=attempt.worker_id,
        status=attempt.status,
        records=attempt.records,
        error_trace=attempt.error_trace,
        log_uri=attempt.log_uri,
        started_at=attempt.started_at,
        finished_at=attempt.finished_at,
    )


def worker_out(worker: Worker) -> WorkerOut:
    online = bool(
        worker.last_seen_at and utcnow() - worker.last_seen_at < timedelta(seconds=WORKER_ONLINE_SECONDS)
    )
    return WorkerOut(
        id=worker.id,
        hostname=worker.hostname,
        platform=worker.platform,
        tags=worker.tags or [],
        slots=worker.slots,
        active_shards=worker.active_shards,
        online=online,
        last_seen_at=worker.last_seen_at,
    )
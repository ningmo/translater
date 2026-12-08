"""Prometheus 指标（文本格式，无需额外依赖）。"""

from __future__ import annotations

from datetime import timedelta

from fastapi import APIRouter, Depends
from fastapi.responses import PlainTextResponse
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from ..db import get_db
from ..models import Batch, Schedule, Shard, Worker, utcnow

router = APIRouter(tags=["监控"])


@router.get("/metrics", response_class=PlainTextResponse)
def metrics(db: Session = Depends(get_db)) -> str:
    lines: list[str] = []

    batch_counts = dict(
        db.execute(select(Batch.status, func.count(Batch.id)).group_by(Batch.status)).all()
    )
    lines.append("# HELP collector_batches 批次数量（按状态）")
    lines.append("# TYPE collector_batches gauge")
    for status in ("pending", "splitting", "running", "paused", "success", "partial", "failed", "cancelled"):
        lines.append(f'collector_batches{{status="{status}"}} {int(batch_counts.get(status, 0))}')

    shard_counts = dict(
        db.execute(select(Shard.status, func.count(Shard.id)).group_by(Shard.status)).all()
    )
    lines.append("# HELP collector_shards 分片数量（按状态）")
    lines.append("# TYPE collector_shards gauge")
    for status in ("pending", "running", "retry_wait", "split", "success", "failed", "cancelled"):
        lines.append(f'collector_shards{{status="{status}"}} {int(shard_counts.get(status, 0))}')

    online_cutoff = utcnow() - timedelta(seconds=60)
    online = db.scalar(
        select(func.count()).select_from(Worker).where(Worker.last_seen_at >= online_cutoff)
    ) or 0
    workers_total = db.scalar(select(func.count()).select_from(Worker)) or 0
    lines.append("# HELP collector_workers Worker 数量")
    lines.append("# TYPE collector_workers gauge")
    lines.append(f'collector_workers{{state="online"}} {int(online)}')
    lines.append(f'collector_workers{{state="total"}} {int(workers_total)}')

    records = db.scalar(select(func.coalesce(func.sum(Batch.record_count), 0))) or 0
    lines.append("# HELP collector_records_total 批次累计写入记录数")
    lines.append("# TYPE collector_records_total counter")
    lines.append(f"collector_records_total {int(records)}")

    schedules_enabled = db.scalar(
        select(func.count()).select_from(Schedule).where(Schedule.enabled.is_(True))
    ) or 0
    lines.append("# HELP collector_schedules_enabled 启用中的调度数")
    lines.append("# TYPE collector_schedules_enabled gauge")
    lines.append(f"collector_schedules_enabled {int(schedules_enabled)}")

    lines.append("# HELP collector_queue_pending 待执行分片数")
    lines.append("# TYPE collector_queue_pending gauge")
    lines.append(f"collector_queue_pending {int(shard_counts.get('pending', 0))}")

    return "\n".join(lines) + "\n"
"""告警：批次失败 / 部分成功、拆分截断、长时间无进度。

配置 ``COLLECTOR_ALERT_WEBHOOK_URL`` 后发送 JSON POST，同时始终落库到 notification 表。
"""

from __future__ import annotations

import logging
from datetime import timedelta
from typing import Any

import requests
from sqlalchemy import select
from sqlalchemy.orm import Session

from ..config import settings
from ..models import Batch, Notification, Task, utcnow

logger = logging.getLogger(__name__)

TERMINAL = {"success", "partial", "failed", "cancelled"}


def notify(
    db: Session,
    *,
    level: str,
    kind: str,
    title: str,
    message: str,
    batch_id: int | None = None,
    workflow_run_id: int | None = None,
) -> Notification:
    delivered = False
    error = None
    url = settings.alert_webhook_url.strip()

    if url:
        payload: dict[str, Any] = {
            "level": level,
            "kind": kind,
            "title": title,
            "message": message,
            "batch_id": batch_id,
            "workflow_run_id": workflow_run_id,
        }
        try:
            response = requests.post(url, json=payload, timeout=5)
            delivered = response.ok
            if not response.ok:
                error = f"HTTP {response.status_code}: {response.text[:200]}"
        except Exception as exc:  # noqa: BLE001 - 告警失败不能影响主流程
            error = f"{exc.__class__.__name__}: {exc}"
            logger.warning("告警发送失败：%s", error)

    notification = Notification(
        level=level,
        kind=kind,
        title=title,
        message=message,
        batch_id=batch_id,
        workflow_run_id=workflow_run_id,
        channel="webhook" if url else "local",
        delivered=delivered,
        error=error,
    )
    db.add(notification)
    db.commit()
    db.refresh(notification)
    return notification


def notify_batch(db: Session, batch: Batch) -> Notification | None:
    if batch.status not in ("failed", "partial"):
        return None
    task = db.get(Task, batch.task_id)
    task_name = task.name if task else f"#{batch.task_id}"
    level = "error" if batch.status == "failed" else "warning"
    title = f"批次 #{batch.id} {'失败' if batch.status == 'failed' else '部分成功'}"
    message = (
        f"任务「{task_name}」批次 #{batch.id} 结束：{batch.status}，"
        f"记录 {batch.record_count}，分片 {batch.done_shards}/{batch.total_shards}"
    )
    if batch.error:
        message += f"，错误：{batch.error[:300]}"
    return notify(
        db,
        level=level,
        kind=f"batch_{batch.status}",
        title=title,
        message=message,
        batch_id=batch.id,
        workflow_run_id=batch.workflow_run_id,
    )


def notify_truncated(db: Session, batch: Batch, probes: int, shards: int) -> Notification | None:
    return notify(
        db,
        level="warning",
        kind="split_truncated",
        title=f"批次 #{batch.id} 拆分存在截断",
        message=(
            f"批次 #{batch.id} 拆分时探测 {probes} 次，生成 {shards} 个分片，"
            "仍有分片超过单查询上限且无法继续拆分，数据可能不完整。"
        ),
        batch_id=batch.id,
        workflow_run_id=batch.workflow_run_id,
    )


def scan_stalled_batches(db: Session) -> int:
    """运行中但长时间没有进度更新的批次，每个批次只告警一次。"""
    threshold = utcnow() - timedelta(seconds=settings.alert_stall_seconds)
    batches = db.scalars(
        select(Batch).where(Batch.status == "running", Batch.updated_at < threshold)
    ).all()

    sent = 0
    for batch in batches:
        exists = db.scalar(
            select(Notification.id)
            .where(Notification.kind == "batch_stalled", Notification.batch_id == batch.id)
            .limit(1)
        )
        if exists:
            continue
        task = db.get(Task, batch.task_id)
        notify(
            db,
            level="warning",
            kind="batch_stalled",
            title=f"批次 #{batch.id} 长时间无进度",
            message=(
                f"任务「{task.name if task else batch.task_id}」批次 #{batch.id} "
                f"超过 {settings.alert_stall_seconds // 60} 分钟没有进度更新，"
                "请检查 Worker 与目标站点。"
            ),
            batch_id=batch.id,
            workflow_run_id=batch.workflow_run_id,
        )
        sent += 1
    return sent


def send_test(db: Session) -> Notification:
    return notify(
        db,
        level="info",
        kind="test",
        title="测试告警",
        message="这是一条来自数据采集平台的测试告警。",
    )
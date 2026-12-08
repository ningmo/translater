"""告警记录与测试。"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query
from sqlalchemy import select
from sqlalchemy.orm import Session

from ..db import get_db
from ..models import Notification
from ..schemas import NotificationOut
from ..services.alerts import send_test

router = APIRouter(prefix="/notifications", tags=["告警"])


@router.get("", response_model=list[NotificationOut])
def list_notifications(
    level: str | None = None,
    limit: int = Query(default=50, ge=1, le=500),
    db: Session = Depends(get_db),
) -> list[NotificationOut]:
    stmt = select(Notification).order_by(Notification.id.desc()).limit(limit)
    if level:
        stmt = stmt.where(Notification.level == level)
    items = db.scalars(stmt).all()
    return [
        NotificationOut(
            id=item.id,
            level=item.level,
            kind=item.kind,
            title=item.title,
            message=item.message,
            batch_id=item.batch_id,
            workflow_run_id=item.workflow_run_id,
            channel=item.channel,
            delivered=item.delivered,
            error=item.error,
            created_at=item.created_at,
        )
        for item in items
    ]


@router.post("/test", response_model=NotificationOut)
def test_notification(db: Session = Depends(get_db)) -> NotificationOut:
    item = send_test(db)
    return NotificationOut(
        id=item.id,
        level=item.level,
        kind=item.kind,
        title=item.title,
        message=item.message,
        batch_id=item.batch_id,
        workflow_run_id=item.workflow_run_id,
        channel=item.channel,
        delivered=item.delivered,
        error=item.error,
        created_at=item.created_at,
    )
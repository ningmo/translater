"""调度管理：为任务或工作流配置 cron / 间隔 / 一次性触发。"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy import select
from sqlalchemy.orm import Session

from ..db import get_db
from ..models import Schedule, Task, Workflow, utcnow
from ..schemas import ScheduleCreate, ScheduleOut, ScheduleUpdate
from ..services.scheduler import ScheduleError, compute_next, describe_schedule, parse_next_run

router = APIRouter(prefix="/schedules", tags=["调度"])


def _target_name(db: Session, schedule: Schedule) -> str | None:
    if schedule.task_id is not None:
        task = db.get(Task, schedule.task_id)
        return task.name if task else None
    if schedule.workflow_id is not None:
        workflow = db.get(Workflow, schedule.workflow_id)
        return workflow.name if workflow else None
    return None


def _get_schedule(db: Session, schedule_id: int) -> Schedule:
    schedule = db.get(Schedule, schedule_id)
    if schedule is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"调度 {schedule_id} 不存在")
    return schedule


def _out(db: Session, schedule: Schedule) -> ScheduleOut:
    return ScheduleOut(**describe_schedule(schedule, _target_name(db, schedule)))


@router.get("", response_model=list[ScheduleOut])
def list_schedules(
    task_id: int | None = None,
    db: Session = Depends(get_db),
) -> list[ScheduleOut]:
    stmt = select(Schedule).order_by(Schedule.id)
    if task_id is not None:
        stmt = stmt.where(Schedule.task_id == task_id)
    return [_out(db, schedule) for schedule in db.scalars(stmt).all()]


@router.post("", response_model=ScheduleOut, status_code=status.HTTP_201_CREATED)
def create_schedule(payload: ScheduleCreate, db: Session = Depends(get_db)) -> ScheduleOut:
    if payload.task_id is None and payload.workflow_id is None:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "task_id 与 workflow_id 至少填一个")
    if payload.task_id is not None and db.get(Task, payload.task_id) is None:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "任务不存在")
    if payload.workflow_id is not None and db.get(Workflow, payload.workflow_id) is None:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "工作流不存在")

    try:
        next_run = parse_next_run(payload.kind, payload.expr)
    except ScheduleError as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc

    schedule = Schedule(
        task_id=payload.task_id,
        workflow_id=payload.workflow_id,
        kind=payload.kind,
        expr=payload.expr,
        enabled=payload.enabled,
        skip_if_running=payload.skip_if_running,
        next_run_at=next_run,
    )
    db.add(schedule)
    db.commit()
    db.refresh(schedule)
    return _out(db, schedule)


@router.patch("/{schedule_id}", response_model=ScheduleOut)
def update_schedule(
    schedule_id: int,
    payload: ScheduleUpdate,
    db: Session = Depends(get_db),
) -> ScheduleOut:
    schedule = _get_schedule(db, schedule_id)
    data = payload.model_dump(exclude_unset=True)

    kind = data.get("kind", schedule.kind)
    expr = data.get("expr", schedule.expr)
    try:
        next_run = parse_next_run(kind, expr)
    except ScheduleError as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc

    schedule.kind = kind
    schedule.expr = expr
    schedule.next_run_at = next_run if data.get("enabled", schedule.enabled) else None
    if "enabled" in data:
        schedule.enabled = data["enabled"]
    if "skip_if_running" in data:
        schedule.skip_if_running = data["skip_if_running"]

    db.commit()
    db.refresh(schedule)
    return _out(db, schedule)


@router.post("/{schedule_id}/trigger", response_model=ScheduleOut)
def trigger_schedule(schedule_id: int, db: Session = Depends(get_db)) -> ScheduleOut:
    """立即执行一次：把 next_run_at 拉到现在，由调度线程处理（走同一防重入路径）。

    once 类型触发后 next_run_at 会被调度线程原子置空，无需在此停用；
    停用会导致调度器把 once 触发误判为「手动触发后停用」而跳过执行。
    """
    schedule = _get_schedule(db, schedule_id)
    if not schedule.enabled:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "调度已停用")
    schedule.next_run_at = utcnow()
    db.commit()
    return _out(db, schedule)


@router.delete("/{schedule_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_schedule(schedule_id: int, db: Session = Depends(get_db)) -> None:
    schedule = _get_schedule(db, schedule_id)
    db.delete(schedule)
    db.commit()


@router.post("/preview")
def preview_expr(payload: ScheduleUpdate) -> dict[str, object]:
    """校验表达式并返回接下来 3 次运行时间（不落库）。"""
    from croniter import croniter

    try:
        next_run = parse_next_run(payload.kind or "cron", payload.expr or "")
    except ScheduleError as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc

    upcoming: list[str] = []
    if (payload.kind or "cron") == "cron":
        from datetime import datetime

        from ..models import utcnow

        iterator = croniter(payload.expr or "", utcnow().replace(tzinfo=None))
        for _ in range(3):
            moment: datetime = iterator.get_next(datetime)
            upcoming.append(moment.isoformat(sep=" ", timespec="seconds"))
    return {"next_run_at": next_run, "upcoming": upcoming}
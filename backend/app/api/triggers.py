"""事件触发器：Webhook 与文件到达。"""

from __future__ import annotations

import uuid
from pathlib import Path
from typing import Any

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Request, status
from sqlalchemy import select
from sqlalchemy.orm import Session

from ..config import settings
from ..db import SessionLocal, get_db
from ..models import Batch, Task, Trigger, Workflow
from ..schemas import HookFireResult, TriggerCreate, TriggerOut, TriggerUpdate
from ..services.splitting import split_batch_task
from ..services.triggers import TriggerError, build_trigger_out_masked, fire_trigger
from ..storage import Storage, get_storage_dep

router = APIRouter(prefix="/triggers", tags=["触发器"])
hooks_router = APIRouter(prefix="/hooks", tags=["触发器"])


def _get_trigger(db: Session, trigger_id: int) -> Trigger:
    trigger = db.get(Trigger, trigger_id)
    if trigger is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"触发器 {trigger_id} 不存在")
    return trigger


def _target_name(db: Session, trigger: Trigger) -> str | None:
    if trigger.task_id is not None:
        task = db.get(Task, trigger.task_id)
        return task.name if task else None
    if trigger.workflow_id is not None:
        workflow = db.get(Workflow, trigger.workflow_id)
        return workflow.name if workflow else None
    return None


def _is_viewer(request: Request) -> bool:
    return bool(settings.rbac_enabled) and getattr(request.state, "role", None) == "viewer"


def _out(db: Session, trigger: Trigger, request: Request) -> TriggerOut:
    return TriggerOut(
        **build_trigger_out_masked(
            trigger, _target_name(db, trigger), viewer=_is_viewer(request)
        )
    )


def _schedule_split(background_tasks: BackgroundTasks, db: Session, batch_id: int, request: Request, storage: Storage) -> None:
    batch = db.get(Batch, batch_id)
    if batch is not None and batch.status == "splitting":
        factory = getattr(request.app.state, "session_factory", SessionLocal)
        background_tasks.add_task(split_batch_task, batch_id, storage, factory)


@router.get("", response_model=list[TriggerOut])
def list_triggers(request: Request, db: Session = Depends(get_db)) -> list[TriggerOut]:
    triggers = db.scalars(select(Trigger).order_by(Trigger.id.desc())).all()
    return [_out(db, trigger, request) for trigger in triggers]


@router.post("", response_model=TriggerOut, status_code=status.HTTP_201_CREATED)
def create_trigger(payload: TriggerCreate, request: Request, db: Session = Depends(get_db)) -> TriggerOut:
    if (payload.task_id is None) == (payload.workflow_id is None):
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "task_id 与 workflow_id 必须且只能填一个")

    if payload.task_id is not None and db.get(Task, payload.task_id) is None:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "任务不存在")
    if payload.workflow_id is not None and db.get(Workflow, payload.workflow_id) is None:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "工作流不存在")

    if payload.kind == "file":
        if payload.task_id is None:
            raise HTTPException(status.HTTP_400_BAD_REQUEST, "文件触发器只能绑定任务")
        if not payload.directory:
            raise HTTPException(status.HTTP_400_BAD_REQUEST, "文件触发器需要填写监听目录")
        directory = Path(payload.directory)
        if not directory.exists():
            raise HTTPException(status.HTTP_400_BAD_REQUEST, "监听目录不存在")

    trigger = Trigger(
        name=payload.name,
        task_id=payload.task_id,
        workflow_id=payload.workflow_id,
        kind=payload.kind,
        token=uuid.uuid4().hex,
        directory=payload.directory,
        pattern=payload.pattern or "*",
        param_name=payload.param_name or "file_path",
        params=payload.params or {},
        enabled=payload.enabled,
    )
    db.add(trigger)
    db.commit()
    db.refresh(trigger)
    return _out(db, trigger, request)


@router.patch("/{trigger_id}", response_model=TriggerOut)
def update_trigger(
    trigger_id: int, payload: TriggerUpdate, request: Request, db: Session = Depends(get_db)
) -> TriggerOut:
    trigger = _get_trigger(db, trigger_id)
    data = payload.model_dump(exclude_unset=True)
    for field in ("name", "directory", "pattern", "param_name", "params", "enabled"):
        if field in data and data[field] is not None:
            setattr(trigger, field, data[field])
    db.commit()
    db.refresh(trigger)
    return _out(db, trigger, request)


@router.delete("/{trigger_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_trigger(trigger_id: int, db: Session = Depends(get_db)) -> None:
    trigger = _get_trigger(db, trigger_id)
    db.delete(trigger)
    db.commit()


@router.post("/{trigger_id}/fire", response_model=HookFireResult)
def fire(
    trigger_id: int,
    background_tasks: BackgroundTasks,
    request: Request,
    db: Session = Depends(get_db),
    storage: Storage = Depends(get_storage_dep),
) -> HookFireResult:
    trigger = _get_trigger(db, trigger_id)
    factory = getattr(request.app.state, "session_factory", SessionLocal)
    try:
        result = fire_trigger(db, trigger, storage=storage, session_factory=factory)
    except TriggerError as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc
    if result.get("batch_id"):
        _schedule_split(background_tasks, db, result["batch_id"], request, storage)
    return HookFireResult(**result)


@hooks_router.post("/{token}", response_model=HookFireResult)
def fire_hook(
    token: str,
    background_tasks: BackgroundTasks,
    request: Request,
    payload: dict[str, Any] | None = None,
    db: Session = Depends(get_db),
    storage: Storage = Depends(get_storage_dep),
) -> HookFireResult:
    trigger = db.scalar(select(Trigger).where(Trigger.token == token))
    if trigger is None or not trigger.enabled:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "触发器不存在或已停用")

    params: dict[str, Any] | None = None
    if isinstance(payload, dict):
        candidate = payload.get("params") if isinstance(payload.get("params"), dict) else payload
        params = {str(key): value for key, value in candidate.items()}

    factory = getattr(request.app.state, "session_factory", SessionLocal)
    try:
        result = fire_trigger(
            db, trigger, params=params, storage=storage, session_factory=factory
        )
    except TriggerError as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc
    if result.get("batch_id"):
        _schedule_split(background_tasks, db, result["batch_id"], request, storage)
    return HookFireResult(**result)

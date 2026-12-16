"""任务管理：创建、更新、手动触发批次与试运行。"""

from __future__ import annotations

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, Request, status
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from collector_core.datasource import normalize_table_name

from ..config import settings
from ..db import SessionLocal, get_db
from ..models import Backfill, Batch, DataSource, Task, TaskGroup, TaskPackage
from ..schemas import (
    BackfillOut,
    BackfillRequest,
    BatchList,
    BatchOut,
    PreviewOut,
    PreviewRequest,
    RunTaskRequest,
    TaskCreate,
    TaskList,
    TaskOut,
    TaskUpdate,
)
from ..services.backfill import create_backfill, split_backfill_batches
from ..services.execution import ExecutionError, assert_package_approved, create_batch
from ..services.serialize import batch_out
from ..services.splitting import split_batch_task
from ..services.tasks import to_task_out, validate_task_params
from ..services.trial import TrialError, run_trial
from ..storage import Storage, get_storage_dep

router = APIRouter(prefix="/tasks", tags=["任务"])


def _get_task(db: Session, task_id: int) -> Task:
    task = db.get(Task, task_id)
    if task is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"任务 {task_id} 不存在")
    return task


def _get_package(db: Session, package_id: int) -> TaskPackage:
    package = db.get(TaskPackage, package_id)
    if package is None:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, f"任务包 {package_id} 不存在")
    try:
        assert_package_approved(package)
    except ExecutionError as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc
    return package


@router.get("", response_model=TaskList)
def list_tasks(
    group_id: int | None = None,
    q: str | None = None,
    enabled: bool | None = None,
    limit: int = Query(default=20, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db),
) -> TaskList:
    stmt = select(Task)
    if group_id is not None:
        stmt = stmt.where(Task.group_id == group_id)
    if q:
        stmt = stmt.where(Task.name.ilike(f"%{q}%"))
    if enabled is not None:
        stmt = stmt.where(Task.enabled.is_(enabled))

    total = db.scalar(select(func.count()).select_from(stmt.subquery())) or 0
    tasks = db.scalars(
        stmt.order_by(Task.created_at.desc(), Task.id.desc()).limit(limit).offset(offset)
    ).all()
    return TaskList(total=total, items=[TaskOut(**to_task_out(task)) for task in tasks])


@router.post("", response_model=TaskOut, status_code=status.HTTP_201_CREATED)
def create_task(payload: TaskCreate, db: Session = Depends(get_db)) -> TaskOut:
    package = _get_package(db, payload.package_id)

    if payload.group_id is not None and db.get(TaskGroup, payload.group_id) is None:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "分组不存在")
    if payload.data_source_id is not None and db.get(DataSource, payload.data_source_id) is None:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "数据源不存在")

    errors = validate_task_params(package.manifest, payload.params)
    if errors:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, {"message": "任务参数不合法", "errors": errors})

    if payload.target_table:
        try:
            normalize_table_name(payload.target_table)
        except ValueError as exc:
            raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc

    task = Task(
        name=payload.name,
        description=payload.description,
        group_id=payload.group_id,
        package_id=payload.package_id,
        params=payload.params,
        data_source_id=payload.data_source_id,
        target_table=payload.target_table,
        write_mode=payload.write_mode,
        retry_policy=payload.retry_policy.model_dump(),
        split_strategy=payload.split_strategy.model_dump(),
        timeout_s=payload.timeout_s,
        concurrency=payload.concurrency,
        enabled=payload.enabled,
    )
    db.add(task)
    db.commit()
    db.refresh(task)

    if not task.target_table:
        task.target_table = f"collector_{task.id}"
        db.commit()
        db.refresh(task)

    return TaskOut(**to_task_out(task))


@router.get("/{task_id}", response_model=TaskOut)
def get_task(task_id: int, db: Session = Depends(get_db)) -> TaskOut:
    return TaskOut(**to_task_out(_get_task(db, task_id)))


@router.patch("/{task_id}", response_model=TaskOut)
def update_task(task_id: int, payload: TaskUpdate, db: Session = Depends(get_db)) -> TaskOut:
    task = _get_task(db, task_id)
    data = payload.model_dump(exclude_unset=True)

    if "params" in data and data["params"] is not None:
        errors = validate_task_params(task.package.manifest, data["params"])
        if errors:
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST, {"message": "任务参数不合法", "errors": errors}
            )
        task.params = data["params"]
    if "target_table" in data and data["target_table"]:
        try:
            normalize_table_name(data["target_table"])
        except ValueError as exc:
            raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc
        task.target_table = data["target_table"]
    if "group_id" in data:
        if data["group_id"] is not None and db.get(TaskGroup, data["group_id"]) is None:
            raise HTTPException(status.HTTP_400_BAD_REQUEST, "分组不存在")
        task.group_id = data["group_id"]
    if "data_source_id" in data:
        if data["data_source_id"] is not None and db.get(DataSource, data["data_source_id"]) is None:
            raise HTTPException(status.HTTP_400_BAD_REQUEST, "数据源不存在")
        task.data_source_id = data["data_source_id"]
    if "retry_policy" in data and data["retry_policy"] is not None:
        task.retry_policy = data["retry_policy"]
    if "split_strategy" in data and data["split_strategy"] is not None:
        task.split_strategy = data["split_strategy"]
    for field in ("name", "description", "write_mode", "timeout_s", "concurrency", "enabled"):
        if field in data and data[field] is not None:
            setattr(task, field, data[field])

    db.commit()
    db.refresh(task)
    return TaskOut(**to_task_out(task))


@router.delete("/{task_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_task(task_id: int, db: Session = Depends(get_db)) -> None:
    task = _get_task(db, task_id)
    active = db.scalar(
        select(func.count())
        .select_from(Batch)
        .where(Batch.task_id == task_id, Batch.status.in_(("pending", "running", "paused", "splitting")))
    )
    if active:
        raise HTTPException(status.HTTP_409_CONFLICT, "任务有进行中的批次，请先取消")
    db.delete(task)
    db.commit()


@router.post("/{task_id}/run", response_model=BatchOut, status_code=status.HTTP_201_CREATED)
def run_task(
    task_id: int,
    background_tasks: BackgroundTasks,
    request: Request,
    payload: RunTaskRequest | None = None,
    db: Session = Depends(get_db),
    storage: Storage = Depends(get_storage_dep),
) -> BatchOut:
    task = _get_task(db, task_id)
    try:
        batch = create_batch(
            db,
            task,
            trigger_kind="manual",
            params_override=(payload.params_override if payload else None),
        )
    except ExecutionError as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc

    factory = getattr(request.app.state, "session_factory", SessionLocal)
    background_tasks.add_task(split_batch_task, batch.id, storage, factory)
    return batch_out(batch, task.name)


@router.post("/{task_id}/backfill", response_model=BackfillOut, status_code=status.HTTP_201_CREATED)
def backfill_task(
    task_id: int,
    payload: BackfillRequest,
    background_tasks: BackgroundTasks,
    request: Request,
    db: Session = Depends(get_db),
    storage: Storage = Depends(get_storage_dep),
) -> BackfillOut:
    task = _get_task(db, task_id)
    try:
        backfill, batches = create_backfill(
            db,
            task,
            param_name=payload.param_name,
            date_from=payload.date_from,
            date_to=payload.date_to,
            step_days=payload.step_days,
        )
    except ExecutionError as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc

    factory = getattr(request.app.state, "session_factory", SessionLocal)
    background_tasks.add_task(
        split_backfill_batches, [batch.id for batch in batches], storage, factory
    )
    return BackfillOut(
        id=backfill.id,
        task_id=backfill.task_id,
        param_name=backfill.param_name,
        date_from=backfill.date_from,
        date_to=backfill.date_to,
        step_days=backfill.step_days,
        total_batches=backfill.total_batches,
        batch_ids=[batch.id for batch in batches],
        created_at=backfill.created_at,
    )


@router.get("/{task_id}/backfills", response_model=list[BackfillOut])
def list_backfills(task_id: int, db: Session = Depends(get_db)) -> list[BackfillOut]:
    _get_task(db, task_id)
    backfills = db.scalars(
        select(Backfill).where(Backfill.task_id == task_id).order_by(Backfill.id.desc())
    ).all()
    if not backfills:
        return []

    rows = db.execute(
        select(Batch.id, Batch.backfill_id).where(
            Batch.backfill_id.in_([item.id for item in backfills])
        )
    ).all()
    grouped: dict[int, list[int]] = {}
    for batch_id, backfill_id in rows:
        grouped.setdefault(backfill_id, []).append(batch_id)

    return [
        BackfillOut(
            id=item.id,
            task_id=item.task_id,
            param_name=item.param_name,
            date_from=item.date_from,
            date_to=item.date_to,
            step_days=item.step_days,
            total_batches=item.total_batches,
            batch_ids=grouped.get(item.id, []),
            created_at=item.created_at,
        )
        for item in backfills
    ]


@router.get("/{task_id}/batches", response_model=BatchList)
def list_task_batches(
    task_id: int,
    limit: int = Query(default=20, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db),
) -> BatchList:
    task = _get_task(db, task_id)
    stmt = select(Batch).where(Batch.task_id == task_id)
    total = db.scalar(select(func.count()).select_from(stmt.subquery())) or 0
    batches = db.scalars(
        stmt.order_by(Batch.created_at.desc(), Batch.id.desc()).limit(limit).offset(offset)
    ).all()
    return BatchList(total=total, items=[batch_out(b, task.name) for b in batches])


@router.post("/{task_id}/preview", response_model=PreviewOut)
def preview_task(
    task_id: int,
    payload: PreviewRequest,
    db: Session = Depends(get_db),
    storage: Storage = Depends(get_storage_dep),
) -> PreviewOut:
    task = _get_task(db, task_id)
    package = task.package
    try:
        assert_package_approved(package)
    except ExecutionError as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc
    params = {**(task.params or {}), **(payload.params or {})}
    try:
        result = run_trial(package, storage, params, limit=payload.limit)
    except TrialError as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc

    return PreviewOut(
        records=result.get("records", []),
        schema_def=result.get("schema_def", {}),
        sampled=result.get("sampled", 0),
        elapsed_ms=result.get("elapsed_ms", 0),
    )
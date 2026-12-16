"""工作流：DAG 定义、运行、运行记录与失败节点重跑。"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from datetime import datetime

from ..db import SessionLocal, get_db
from ..models import Batch, Task, TaskGroup, Workflow, WorkflowRun, utcnow
from ..schemas import (
    WorkflowCreate,
    WorkflowNodeRun,
    WorkflowOut,
    TimelineOut,
    TimelineRow,
    WorkflowRunDetail,
    WorkflowRunOut,
    WorkflowUpdate,
)
from ..services.workflow import (
    WorkflowError,
    cancel_run,
    dag_nodes,
    expand_foreach,
    pause_run,
    retry_failed_nodes,
    resume_run,
    start_workflow_run,
    validate_dag,
    workflow_summary,
)
from ..storage import Storage, get_storage_dep

router = APIRouter(prefix="/workflows", tags=["工作流"])
runs_router = APIRouter(prefix="/workflow-runs", tags=["工作流"])


def _get_workflow(db: Session, workflow_id: int) -> Workflow:
    workflow = db.get(Workflow, workflow_id)
    if workflow is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"工作流 {workflow_id} 不存在")
    return workflow


def _get_run(db: Session, run_id: int) -> WorkflowRun:
    run = db.get(WorkflowRun, run_id)
    if run is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"运行记录 {run_id} 不存在")
    return run


def _out(workflow: Workflow) -> WorkflowOut:
    return WorkflowOut(
        id=workflow.id,
        name=workflow.name,
        group_id=workflow.group_id,
        description=workflow.description,
        dag=workflow.dag or {},
        timeout_s=workflow.timeout_s or 0,
        enabled=workflow.enabled,
        node_count=len(dag_nodes(workflow.dag)),
        created_at=workflow.created_at,
        updated_at=workflow.updated_at,
    )


def _run_out(db: Session, run: WorkflowRun) -> WorkflowRunOut:
    workflow = db.get(Workflow, run.workflow_id)
    return WorkflowRunOut(
        **workflow_summary(run),
        workflow_name=workflow.name if workflow else None,
    )


def _run_detail(db: Session, run: WorkflowRun) -> WorkflowRunDetail:
    workflow = db.get(Workflow, run.workflow_id)
    states = (run.stats or {}).get("nodes") or {}
    nodes: list[WorkflowNodeRun] = []
    for node in dag_nodes(expand_foreach(workflow.dag) if workflow else None):
        state = states.get(node["id"]) or {}
        task = db.get(Task, node.get("task_id") or -1)
        nodes.append(
            WorkflowNodeRun(
                id=node["id"],
                task_id=node.get("task_id") or 0,
                task_name=task.name if task else None,
                alias=node.get("alias"),
                status=state.get("status") or "pending",
                on_error=node.get("on_error") or [],
                outputs=state.get("outputs") or {},
                batch_id=state.get("batch_id"),
                attempts=int(state.get("attempts") or 0),
                records=int(state.get("records") or 0),
                error=state.get("error"),
                started_at=state.get("started_at"),
                finished_at=state.get("finished_at"),
                depends_on=node.get("depends_on") or [],
            )
        )
    return WorkflowRunDetail(
        **_run_out(db, run).model_dump(),
        nodes=nodes,
    )


@router.get("", response_model=list[WorkflowOut])
def list_workflows(
    group_id: int | None = None,
    db: Session = Depends(get_db),
) -> list[WorkflowOut]:
    stmt = select(Workflow).order_by(Workflow.id.desc())
    if group_id is not None:
        stmt = stmt.where(Workflow.group_id == group_id)
    return [_out(workflow) for workflow in db.scalars(stmt).all()]


@router.post("", response_model=WorkflowOut, status_code=status.HTTP_201_CREATED)
def create_workflow(payload: WorkflowCreate, db: Session = Depends(get_db)) -> WorkflowOut:
    if payload.group_id is not None and db.get(TaskGroup, payload.group_id) is None:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "分组不存在")

    dag = payload.dag.model_dump()
    errors = validate_dag(db, dag)
    if errors:
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST, {"message": "DAG 校验失败", "errors": errors}
        )

    workflow = Workflow(
        name=payload.name,
        group_id=payload.group_id,
        description=payload.description,
        dag=dag,
        timeout_s=payload.timeout_s,
        enabled=payload.enabled,
    )
    db.add(workflow)
    db.commit()
    db.refresh(workflow)
    return _out(workflow)


@router.get("/{workflow_id}", response_model=WorkflowOut)
def get_workflow(workflow_id: int, db: Session = Depends(get_db)) -> WorkflowOut:
    return _out(_get_workflow(db, workflow_id))


@router.patch("/{workflow_id}", response_model=WorkflowOut)
def update_workflow(
    workflow_id: int,
    payload: WorkflowUpdate,
    db: Session = Depends(get_db),
) -> WorkflowOut:
    workflow = _get_workflow(db, workflow_id)
    data = payload.model_dump(exclude_unset=True)

    if "dag" in data and data["dag"] is not None:
        active = db.scalar(
            select(func.count())
            .select_from(WorkflowRun)
            .where(
                WorkflowRun.workflow_id == workflow_id,
                WorkflowRun.status.in_(("running", "paused")),
            )
        )
        if active:
            raise HTTPException(status.HTTP_409_CONFLICT, "工作流正在运行或暂停，暂不能修改 DAG")
        errors = validate_dag(db, data["dag"])
        if errors:
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST, {"message": "DAG 校验失败", "errors": errors}
            )
        workflow.dag = data["dag"]

    if "group_id" in data:
        if data["group_id"] is not None and db.get(TaskGroup, data["group_id"]) is None:
            raise HTTPException(status.HTTP_400_BAD_REQUEST, "分组不存在")
        workflow.group_id = data["group_id"]
    if "timeout_s" in data and data["timeout_s"] is not None:
        workflow.timeout_s = data["timeout_s"]
    for field in ("name", "description", "enabled"):
        if field in data and data[field] is not None:
            setattr(workflow, field, data[field])

    db.commit()
    db.refresh(workflow)
    return _out(workflow)


@router.delete("/{workflow_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_workflow(workflow_id: int, db: Session = Depends(get_db)) -> None:
    workflow = _get_workflow(db, workflow_id)
    active = db.scalar(
        select(func.count())
        .select_from(WorkflowRun)
        .where(
            WorkflowRun.workflow_id == workflow_id,
            WorkflowRun.status.in_(("running", "paused")),
        )
    )
    if active:
        raise HTTPException(status.HTTP_409_CONFLICT, "工作流正在运行或暂停，无法删除")
    db.delete(workflow)
    db.commit()


@router.post("/{workflow_id}/run", response_model=WorkflowRunOut, status_code=status.HTTP_201_CREATED)
def run_workflow(
    workflow_id: int,
    request: Request,
    db: Session = Depends(get_db),
    storage: Storage = Depends(get_storage_dep),
) -> WorkflowRunOut:
    factory = getattr(request.app.state, "session_factory", SessionLocal)
    try:
        run = start_workflow_run(
            db,
            workflow_id,
            trigger_kind="manual",
            storage=storage,
            session_factory=factory,
        )
    except WorkflowError as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc
    return _run_out(db, run)


@router.get("/{workflow_id}/runs", response_model=list[WorkflowRunOut])
def list_workflow_runs(
    workflow_id: int,
    limit: int = Query(default=20, ge=1, le=200),
    db: Session = Depends(get_db),
) -> list[WorkflowRunOut]:
    _get_workflow(db, workflow_id)
    runs = db.scalars(
        select(WorkflowRun)
        .where(WorkflowRun.workflow_id == workflow_id)
        .order_by(WorkflowRun.id.desc())
        .limit(limit)
    ).all()
    return [_run_out(db, run) for run in runs]


@runs_router.get("", response_model=list[WorkflowRunOut])
def list_runs(
    workflow_id: int | None = None,
    limit: int = Query(default=30, ge=1, le=200),
    db: Session = Depends(get_db),
) -> list[WorkflowRunOut]:
    stmt = select(WorkflowRun).order_by(WorkflowRun.id.desc()).limit(limit)
    if workflow_id is not None:
        stmt = stmt.where(WorkflowRun.workflow_id == workflow_id)
    return [_run_out(db, run) for run in db.scalars(stmt).all()]


def _parse_iso(value) -> datetime | None:
    if not value:
        return None
    if isinstance(value, datetime):
        return value
    try:
        return datetime.fromisoformat(str(value))
    except ValueError:
        return None


def _run_action(db: Session, run: WorkflowRun, action) -> WorkflowRunDetail:
    try:
        action()
    except WorkflowError as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc
    db.refresh(run)
    return _run_detail(db, run)


@runs_router.post("/{run_id}/pause", response_model=WorkflowRunDetail)
def pause_workflow_run(run_id: int, db: Session = Depends(get_db)) -> WorkflowRunDetail:
    run = _get_run(db, run_id)
    return _run_action(db, run, lambda: pause_run(db, run))


@runs_router.post("/{run_id}/resume", response_model=WorkflowRunDetail)
def resume_workflow_run(
    run_id: int,
    request: Request,
    db: Session = Depends(get_db),
    storage: Storage = Depends(get_storage_dep),
) -> WorkflowRunDetail:
    run = _get_run(db, run_id)
    factory = getattr(request.app.state, "session_factory", SessionLocal)
    return _run_action(db, run, lambda: resume_run(db, run, storage, factory))


@runs_router.post("/{run_id}/cancel", response_model=WorkflowRunDetail)
def cancel_workflow_run(run_id: int, db: Session = Depends(get_db)) -> WorkflowRunDetail:
    run = _get_run(db, run_id)
    return _run_action(db, run, lambda: cancel_run(db, run))


@runs_router.get("/{run_id}/timeline", response_model=TimelineOut)
def run_timeline(run_id: int, db: Session = Depends(get_db)) -> TimelineOut:
    run = _get_run(db, run_id)
    workflow = db.get(Workflow, run.workflow_id)
    states = (run.stats or {}).get("nodes") or {}
    rows: list[TimelineRow] = []
    for node in dag_nodes(expand_foreach(workflow.dag) if workflow else None):
        state = states.get(node["id"]) or {}
        batch = db.get(Batch, state["batch_id"]) if state.get("batch_id") else None
        task = db.get(Task, node.get("task_id") or -1)
        rows.append(
            TimelineRow(
                key=node["id"],
                label=node.get("alias") or node["id"],
                sublabel=task.name if task else None,
                status=state.get("status") or "pending",
                start=batch.started_at if batch else _parse_iso(state.get("started_at")),
                end=batch.finished_at if batch else _parse_iso(state.get("finished_at")),
                records=int(state.get("records") or 0),
                batch_id=state.get("batch_id"),
            )
        )
    return TimelineOut(run_id=run.id, start=run.started_at, end=run.finished_at, rows=rows)


@runs_router.get("/{run_id}", response_model=WorkflowRunDetail)
def get_run(run_id: int, db: Session = Depends(get_db)) -> WorkflowRunDetail:
    return _run_detail(db, _get_run(db, run_id))


@runs_router.post("/{run_id}/retry-failed", response_model=WorkflowRunDetail)
def retry_run(
    run_id: int,
    request: Request,
    db: Session = Depends(get_db),
    storage: Storage = Depends(get_storage_dep),
) -> WorkflowRunDetail:
    run = _get_run(db, run_id)
    factory = getattr(request.app.state, "session_factory", SessionLocal)
    try:
        retry_failed_nodes(db, run, storage=storage, session_factory=factory)
    except WorkflowError as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc
    db.refresh(run)
    return _run_detail(db, run)
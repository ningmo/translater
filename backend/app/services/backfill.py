"""回填：按日期区间为同一任务创建多个批次，每个批次注入一个日期参数。"""

from __future__ import annotations

from datetime import date, timedelta

from collector_sdk.manifest import ManifestError, parse_manifest
from sqlalchemy.orm import Session

from ..models import Backfill, Batch, Task
from ..storage import Storage
from .execution import ExecutionError, create_batch
from .splitting import split_batch_task

MAX_BATCHES = 366


def create_backfill(
    db: Session,
    task: Task,
    *,
    param_name: str,
    date_from: date,
    date_to: date,
    step_days: int = 1,
) -> tuple[Backfill, list[Batch]]:
    if date_from > date_to:
        raise ExecutionError("开始日期不能晚于结束日期")
    if step_days < 1:
        raise ExecutionError("步长必须大于 0")
    if not task.enabled:
        raise ExecutionError("任务已停用")
    if task.data_source_id is None:
        raise ExecutionError("任务尚未配置存储数据源")

    count = (date_to - date_from).days // step_days + 1
    if count > MAX_BATCHES:
        raise ExecutionError(f"单次回填最多 {MAX_BATCHES} 个批次（当前 {count}）")

    try:
        manifest = parse_manifest(task.package.manifest or {}, strict=False)
        param_names = {param.name for param in manifest.params}
    except ManifestError:
        param_names = set()
    if param_names and param_name not in param_names:
        raise ExecutionError(
            f"参数 {param_name} 不在任务包参数定义中，可选：{', '.join(sorted(param_names))}"
        )

    backfill = Backfill(
        task_id=task.id,
        param_name=param_name,
        date_from=date_from,
        date_to=date_to,
        step_days=step_days,
        total_batches=count,
    )
    db.add(backfill)
    db.flush()

    batches: list[Batch] = []
    current = date_from
    while current <= date_to:
        batch = create_batch(
            db,
            task,
            trigger_kind="backfill",
            params_override={param_name: current.isoformat()},
            backfill_id=backfill.id,
        )
        batches.append(batch)
        current += timedelta(days=step_days)

    backfill.total_batches = len(batches)
    db.commit()
    db.refresh(backfill)
    return backfill, batches


def split_backfill_batches(batch_ids: list[int], storage: Storage, session_factory) -> None:
    """后台把回填创建的批次依次拆分（拆分器内部自带异常兜底）。"""
    db = session_factory()
    try:
        for batch_id in batch_ids:
            batch = db.get(Batch, batch_id)
            if batch is not None and batch.status == "splitting":
                split_batch_task(batch_id, storage, session_factory)
    finally:
        db.close()
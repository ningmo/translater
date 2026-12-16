"""批次的拆分编排：后台计算分片、写入拆分树，以及运行时的分片再拆分。"""

from __future__ import annotations

import logging
import shutil
import tempfile
from pathlib import Path
from typing import Any, Callable

from collector_sdk.manifest import Manifest, ManifestError, parse_manifest
from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

from ..models import Batch, Shard, Task, TaskPackage, utcnow
from ..storage import Storage, key_from_uri
from .progress import publish_batch_status
from .ready_queue import enqueue_shards
from .probe import CountProbe
from .splitter import SplitResult, ShardPlan, next_split_children, plan_split

logger = logging.getLogger(__name__)

DEFAULT_STRATEGY: dict[str, Any] = {
    "probe": True,
    "static": False,
    "dimensions": [],
    "max_shards": 200,
    "max_depth": 8,
}


def manifest_of(package: TaskPackage) -> Manifest:
    return parse_manifest(package.manifest or {}, strict=False)


def split_batch_task(
    batch_id: int,
    storage: Storage,
    session_factory: Callable[[], Session],
) -> None:
    """后台执行：计算拆分方案并落库。生产由 BackgroundTasks 调用。"""
    db = session_factory()
    try:
        batch = db.get(Batch, batch_id)
        if batch is None or batch.status != "splitting":
            return

        task = db.get(Task, batch.task_id)
        if task is None:
            _fail(db, batch, "任务不存在", storage=storage, session_factory=session_factory)
            return
        package = db.get(TaskPackage, task.package_id)
        if package is None:
            _fail(db, batch, "任务包不存在", storage=storage, session_factory=session_factory)
            return

        try:
            manifest = manifest_of(package)
        except ManifestError as exc:
            _fail(db, batch, f"manifest 无法解析：{exc}", storage=storage, session_factory=session_factory)
            return

        strategy = {**DEFAULT_STRATEGY, **(task.split_strategy or {})}
        params = dict(batch.params_snapshot or task.params or {})
        result = _run_plan(storage, package, manifest, params, strategy)
        # 拆分期间批次可能被取消/暂停：与 _materialize 同事务原子条件更新，
        # 仍处于 splitting 才落库并置 running，否则放弃本次拆分
        claimed = db.execute(
            update(Batch).where(Batch.id == batch.id, Batch.status == "splitting").values(
                status="running"
            )
        )
        if claimed.rowcount != 1:
            db.rollback()
            db.refresh(batch)
            logger.info(
                "批次 %s 状态已变为 %s，跳过拆分落库", batch.id, batch.status
            )
            return
        shard_ids = _materialize(db, batch, result, manifest, strategy)
        db.commit()
        if shard_ids:
            enqueue_shards(shard_ids)
        if result.truncated:
            from .alerts import notify_truncated

            notify_truncated(db, batch, result.probes, len(result.plans))
        logger.info(
            "批次 %s 拆分完成：%s 个分片，模式 %s，探测 %s 次",
            batch.id,
            len(result.plans),
            result.mode,
            result.probes,
        )
    except Exception as exc:  # noqa: BLE001 - 拆分失败要让批次明确失败
        logger.exception("批次 %s 拆分失败", batch_id)
        db.rollback()
        batch = db.get(Batch, batch_id)
        if batch is not None and batch.status == "splitting":
            _fail(db, batch, f"拆分失败：{exc}", storage=storage, session_factory=session_factory)
    finally:
        db.close()


def _run_plan(
    storage: Storage,
    package: TaskPackage,
    manifest: Manifest,
    params: dict[str, Any],
    strategy: dict[str, Any],
) -> SplitResult:
    if not any(param.splittable for param in manifest.params):
        return SplitResult(plans=[ShardPlan(condition=dict(params))], mode="none")

    with tempfile.TemporaryDirectory(prefix="split-") as tmp:
        zip_path = Path(tmp) / "package.zip"
        with storage.open(key_from_uri(package.file_uri)) as source, zip_path.open("wb") as target:
            shutil.copyfileobj(source, target)

        probe = CountProbe(zip_path) if strategy.get("probe", True) else (lambda _params: None)

        try:
            return plan_split(manifest, params, strategy, probe)
        except Exception as exc:  # noqa: BLE001 - 拆分算法失败时退化为单分片
            logger.exception("拆分计算失败，退化为单分片：%s", exc)
            return SplitResult(plans=[ShardPlan(condition=dict(params))], mode="fallback")


def _materialize(db: Session, batch: Batch, result: SplitResult, manifest: Manifest, strategy: dict[str, Any]) -> list[int]:
    for shard in db.scalars(select(Shard).where(Shard.batch_id == batch.id)).all():
        db.delete(shard)

    plans = result.plans or [ShardPlan(condition=dict(batch.params_snapshot or {}))]
    shard_ids: list[int] = []
    for plan in plans:
        shard = Shard(
            batch_id=batch.id,
            condition=plan.condition,
            estimated_count=plan.estimated,
            split_level=plan.level,
        )
        db.add(shard)
        db.flush()
        shard_ids.append(shard.id)

    batch.total_shards = len(plans)
    batch.done_shards = 0
    batch.failed_shards = 0
    batch.record_count = 0
    # status 由调用方的原子条件更新置为 running；这里只补 started_at/拆分信息
    batch.started_at = utcnow()
    batch.split_info = {
        "mode": result.mode,
        "probes": result.probes,
        "truncated": result.truncated,
        "limit": manifest.limits.max_results_per_query,
        "strategy": {
            "probe": strategy.get("probe", True),
            "static": strategy.get("static", False),
            "dimensions": strategy.get("dimensions") or [],
            "max_shards": strategy.get("max_shards"),
        },
    }
    publish_batch_status(batch.id, "running", record_count=0)
    return shard_ids


def _fail(
    db: Session,
    batch: Batch,
    message: str,
    *,
    storage: Storage | None = None,
    session_factory: Callable[[], Session] | None = None,
) -> None:
    now = utcnow()
    claimed = db.execute(
        update(Batch)
        .where(Batch.id == batch.id, Batch.status == "splitting")
        .values(status="failed", error=message, finished_at=now)
    )
    if claimed.rowcount != 1:
        db.rollback()
        db.refresh(batch)
        logger.info("批次 %s 状态已变为 %s，跳过拆分失败落库", batch.id, batch.status)
        return
    db.commit()
    db.refresh(batch)
    publish_batch_status(batch.id, batch.status)
    # 工作流批次失败也要推进下游节点（on_error 联动）
    if batch.workflow_run_id is not None:
        try:
            from .workflow import on_batch_terminal

            on_batch_terminal(db, batch.id, storage=storage, session_factory=session_factory)
        except Exception:  # noqa: BLE001 - 工作流推进失败不影响状态落库
            logger.exception("批次 %s 工作流推进失败", batch.id)
    try:
        from .alerts import notify_batch

        notify_batch(db, batch)
    except Exception:  # noqa: BLE001 - 告警失败不影响状态落库
        logger.exception("批次 %s 失败告警发送失败", batch.id)


def split_truncated_shard(
    db: Session,
    shard: Shard,
    task: Task | None,
    package: TaskPackage | None,
    batch: Batch,
) -> list[int]:
    """运行时再拆分：分片抓取触达上限时，按下一个可用维度切一刀。

    返回新建子分片的 ID 列表（未改动数据库事务，由调用方提交后入队）；
    无法拆分时返回空列表。
    """
    if task is None or package is None or batch.status != "running":
        return []
    try:
        manifest = manifest_of(package)
    except ManifestError:
        return []

    strategy = {**DEFAULT_STRATEGY, **(task.split_strategy or {})}
    max_depth = int(strategy.get("max_depth") or 8)
    if (shard.split_level or 0) >= max_depth:
        return []
    children = next_split_children(manifest, shard.condition or {}, strategy)
    if not children:
        return []

    max_shards = int(strategy.get("max_shards") or 200)
    # 现有分片排除已被子分片接管的父分片（status == "split"）
    current = (
        db.scalar(
            select(func.count())
            .select_from(Shard)
            .where(Shard.batch_id == batch.id, Shard.status != "split")
        )
        or 0
    )
    if current + len(children) > max_shards:
        return []

    shard.status = "split"
    shard.worker_id = None
    shard.error_message = None
    shard.finished_at = utcnow()
    # 父分片已抓到的数据会由覆盖同一条件的子分片重新抓取（upsert 去重），
    # 计数归零避免批次记录数重复累计。
    shard.record_count = 0

    child_ids: list[int] = []
    for child in children:
        row = Shard(
            batch_id=batch.id,
            condition=child,
            parent_shard_id=shard.id,
            split_level=(shard.split_level or 0) + 1,
        )
        db.add(row)
        db.flush()
        child_ids.append(row.id)

    info = dict(batch.split_info or {})
    info["dynamic_splits"] = int(info.get("dynamic_splits") or 0) + 1
    batch.split_info = info
    return child_ids
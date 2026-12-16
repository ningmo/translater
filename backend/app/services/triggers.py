"""事件触发器：Webhook 与文件到达。

- webhook：每个触发器有独立 token，`POST /api/hooks/{token}` 即触发（token 本身即鉴权）。
- file：调度线程定期扫描目录，发现新文件后以文件路径作为参数触发任务。
"""

from __future__ import annotations

import logging
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from ..config import settings
from ..models import Batch, Task, Trigger, WorkflowRun, utcnow
from ..storage import Storage
from .execution import create_batch
from .splitting import split_batch_task
from .workflow import start_workflow_run

logger = logging.getLogger(__name__)

MAX_SEEN_FILES = 500
_MASK = "******"

# 模块级共享有界线程池：每次扫描不再新建/销毁线程
_TRIGGER_POOL = ThreadPoolExecutor(max_workers=4, thread_name_prefix="trigger-split")


class TriggerError(ValueError):
    pass


def fire_trigger(
    db: Session,
    trigger: Trigger,
    *,
    params: dict[str, Any] | None = None,
    storage: Storage | None = None,
    session_factory=None,
) -> dict[str, int]:
    if not trigger.enabled:
        raise TriggerError("触发器已停用")

    merged = {**(trigger.params or {}), **(params or {})}

    if trigger.task_id is not None:
        task = db.get(Task, trigger.task_id)
        if task is None:
            raise TriggerError("触发器绑定的任务不存在")
        batch = create_batch(
            db,
            task,
            trigger_kind=trigger.kind,
            params_override=merged or None,
        )
        trigger.last_fired_at = utcnow()
        trigger.last_status = f"batch:{batch.id}"
        db.commit()
        return {"batch_id": batch.id}

    if trigger.workflow_id is not None:
        run = start_workflow_run(
            db,
            trigger.workflow_id,
            trigger_kind=trigger.kind,
            storage=storage,
            session_factory=session_factory,
        )
        trigger.last_fired_at = utcnow()
        trigger.last_status = f"run:{run.id}"
        db.commit()
        return {"run_id": run.id}

    raise TriggerError("触发器没有绑定任务或工作流")


def scan_file_triggers(db: Session, storage: Storage | None, session_factory) -> int:
    """扫描文件触发器；返回本次触发的文件数。"""
    triggers = db.scalars(
        select(Trigger).where(Trigger.enabled.is_(True), Trigger.kind == "file")
    ).all()
    fired = 0

    def _launch_split(batch_id: int) -> None:
        try:
            _TRIGGER_POOL.submit(split_batch_task, batch_id, storage, session_factory)
        except RuntimeError:
            # 解释器退出中线程池已关闭：放弃本次后台拆分
            logger.warning("触发器线程池已关闭，跳过批次 %s 的后台拆分", batch_id)

    for trigger in triggers:
        directory = Path(trigger.directory or "")
        if not directory.is_dir():
            continue
        try:
            files = sorted(
                path for path in directory.glob(trigger.pattern or "*") if path.is_file()
            )
        except OSError as exc:
            db.rollback()
            trigger.last_status = f"error: {exc}"
            db.commit()
            continue

        seen = list(trigger.seen_files or [])
        fired_keys: list[str] = []
        for path in files:
            try:
                stat = path.stat()
            except OSError:
                continue
            key = f"{path.name}|{int(stat.st_mtime)}|{stat.st_size}"
            if key in seen:
                continue
            try:
                result = fire_trigger(
                    db,
                    trigger,
                    params={trigger.param_name: str(path.resolve())},
                    storage=storage,
                    session_factory=session_factory,
                )
                # 仅在成功触发后记录 seen_files，失败文件下次重扫
                fired_keys.append(key)
                if "batch_id" in result and storage is not None and session_factory is not None:
                    batch = db.get(Batch, result["batch_id"])
                    if batch is not None and batch.status == "splitting":
                        _launch_split(batch.id)
                fired += 1
            except Exception as exc:  # noqa: BLE001 - 单个文件失败不影响其他
                logger.exception("文件触发器 %s 触发失败", trigger.id)
                # 先回滚残留事务，再记录失败状态并提交
                db.rollback()
                trigger.last_status = f"error: {exc}"
                db.commit()

        if fired_keys:
            trigger.seen_files = (list(trigger.seen_files or []) + fired_keys)[-MAX_SEEN_FILES:]
            db.commit()

    return fired


def build_trigger_out(trigger: Trigger, target_name: str | None = None) -> dict[str, Any]:
    return {
        "id": trigger.id,
        "name": trigger.name,
        "task_id": trigger.task_id,
        "workflow_id": trigger.workflow_id,
        "target_name": target_name,
        "kind": trigger.kind,
        "token": trigger.token,
        "webhook_url": f"/api/hooks/{trigger.token}" if trigger.kind == "webhook" else None,
        "directory": trigger.directory,
        "pattern": trigger.pattern,
        "param_name": trigger.param_name,
        "params": trigger.params or {},
        "enabled": trigger.enabled,
        "last_fired_at": trigger.last_fired_at,
        "last_status": trigger.last_status,
        "created_at": trigger.created_at,
    }


def build_trigger_out_masked(trigger: Trigger, target_name: str | None = None, *, viewer: bool = False) -> dict[str, Any]:
    """viewer 角色下脱敏 token 与 webhook_url。"""
    data = build_trigger_out(trigger, target_name)
    if viewer:
        data["token"] = _MASK
        if data.get("webhook_url"):
            data["webhook_url"] = _MASK
    return data
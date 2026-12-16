"""持久化调度器：cron / 间隔 / 一次性触发，防重入。

不依赖外部进程：API 生命周期内的后台线程每秒扫描 ``schedule`` 表。
API 多实例部署时依赖数据库行锁（``UPDATE ... WHERE next_run_at = ?`` 风格的竞态回收），
单实例部署（当前形态）足够；阶段 7 上多实例时可把扫描迁到独立进程或加分布式锁。
"""

from __future__ import annotations

import logging
import os
import socket
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from typing import Any

from croniter import croniter
from sqlalchemy import select, update
from sqlalchemy.orm import Session, sessionmaker

from ..models import Batch, Schedule, Task, WorkflowRun, utcnow
from .execution import create_batch, housekeeping

logger = logging.getLogger(__name__)

SCAN_INTERVAL = 1.0
MISS_THRESHOLD_SECONDS = 3600  # API 停机期间错过的调度最多补跑一次
_scheduler: "_Scheduler | None" = None


class ScheduleError(ValueError):
    pass


def parse_next_run(kind: str, expr: str, *, base: datetime | None = None) -> datetime:
    """校验并计算下次运行时间（UTC naive）。"""
    base = base or utcnow()
    if kind == "cron":
        try:
            iterator = croniter(expr, base.replace(tzinfo=None))
            return iterator.get_next(datetime)
        except (ValueError, KeyError) as exc:
            raise ScheduleError(f"cron 表达式不合法：{expr}（{exc}）") from exc
    if kind == "interval":
        try:
            seconds = float(expr)
        except ValueError as exc:
            raise ScheduleError(f"间隔必须是秒数：{expr}") from exc
        if seconds < 5:
            raise ScheduleError("间隔不能小于 5 秒")
        return base + timedelta(seconds=seconds)
    if kind == "once":
        try:
            moment = datetime.fromisoformat(expr.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ScheduleError(f"时间格式不合法：{expr}（示例 2026-12-08T09:30:00）") from exc
        if moment.tzinfo is not None:
            # 带时区的时间要换算成 UTC naive，而不是简单丢弃 tzinfo
            moment = moment.astimezone(timezone.utc).replace(tzinfo=None)
        return moment
    raise ScheduleError(f"未知调度类型：{kind}")


def compute_next(kind: str, expr: str, *, base: datetime | None = None) -> datetime | None:
    """once 类型执行后不再有下次；其余返回下次时间。"""
    if kind == "once":
        return None
    return parse_next_run(kind, expr, base=base)


def trigger_due_schedules(db: Session, *, now: datetime | None = None, storage=None, session_factory=None) -> list[int]:
    """扫描到期的调度并触发批次；返回触发的批次 id。"""
    now = now or utcnow()
    triggered: list[int] = []

    schedules = db.scalars(
        select(Schedule).where(
            Schedule.enabled.is_(True),
            Schedule.next_run_at.is_not(None),
            Schedule.next_run_at <= now,
        )
    ).all()

    for schedule in schedules:
        # once 类型的防重入：原子地把 next_run_at 置空
        if schedule.kind == "once":
            result = db.execute(
                update(Schedule)
                .where(Schedule.id == schedule.id, Schedule.next_run_at == schedule.next_run_at)
                .values(next_run_at=None)
            )
            if result.rowcount != 1:
                continue
        else:
            scheduled = schedule.next_run_at
            next_run = compute_next(schedule.kind, schedule.expr, base=now)
            result = db.execute(
                update(Schedule)
                .where(Schedule.id == schedule.id, Schedule.next_run_at == scheduled)
                .values(next_run_at=next_run, last_run_at=now)
            )
            if result.rowcount != 1:
                continue

        schedule.next_run_at = None if schedule.kind == "once" else next_run
        if schedule.kind != "once":
            schedule.last_run_at = now

        try:
            batch_id = _dispatch(db, schedule, now, storage=storage, session_factory=session_factory)
            if batch_id is not None:
                triggered.append(batch_id)
                schedule.last_batch_id = batch_id
        except Exception as exc:  # noqa: BLE001 - 单个调度失败不影响其他
            logger.exception("调度 %s 触发失败", schedule.id)
            schedule.last_status = f"error: {exc}"

    db.commit()
    return triggered


def _dispatch(db: Session, schedule: Schedule, now: datetime, *, storage=None, session_factory=None) -> int | None:
    schedule.last_status = "ok"

    if schedule.task_id is not None:
        task = db.get(Task, schedule.task_id)
        if task is None or not task.enabled:
            schedule.last_status = "skipped: task missing or disabled"
            return None

        if schedule.skip_if_running:
            active = db.scalar(
                select(Batch.id)
                .where(
                    Batch.task_id == task.id,
                    Batch.status.in_(("pending", "running", "paused", "splitting")),
                )
                .limit(1)
            )
            if active is not None:
                schedule.last_status = "skipped: previous batch still active"
                logger.info("调度 %s 跳过：任务 %s 有进行中的批次", schedule.id, task.id)
                return None

        batch = create_batch(db, task, trigger_kind="schedule")
        if storage is not None and session_factory is not None:
            _schedule_split(batch, storage, session_factory)
        return batch.id

    if schedule.workflow_id is not None:
        from .workflow import start_workflow_run

        run = start_workflow_run(
            db,
            schedule.workflow_id,
            trigger_kind="schedule",
            storage=storage,
            session_factory=session_factory,
        )
        schedule.last_status = f"workflow_run:{run.id}"
        return None

    return None


def _schedule_split(batch, storage, session_factory) -> None:
    """调度触发的拆分提交到有界线程池，避免慢拆分阻塞扫描线程。"""
    global _scheduler
    from .splitting import split_batch_task

    scheduler = _scheduler
    if scheduler is not None and scheduler._split_pool is not None:
        try:
            scheduler._split_pool.submit(split_batch_task, batch.id, storage, session_factory)
        except RuntimeError:
            # 解释器退出中线程池已关闭：回退到当前线程同步拆分
            try:
                split_batch_task(batch.id, storage, session_factory)
            except Exception:  # noqa: BLE001 - split_batch_task 内部已兜底
                logger.exception("调度触发批次 %s 拆分失败", batch.id)
        return
    try:
        split_batch_task(batch.id, storage, session_factory)
    except Exception:  # noqa: BLE001 - split_batch_task 内部已兜底
        logger.exception("调度触发批次 %s 拆分失败", batch.id)


def catch_up_missed(db: Session) -> None:
    """API 启动时：把停机期间错过的 next_run_at 拉回到现在（最多补跑一次）。"""
    now = utcnow()
    threshold = now - timedelta(seconds=MISS_THRESHOLD_SECONDS)
    db.execute(
        update(Schedule)
        .where(
            Schedule.enabled.is_(True),
            Schedule.kind != "once",
            Schedule.next_run_at.is_not(None),
            Schedule.next_run_at < threshold,
        )
        .values(next_run_at=now)
    )
    db.execute(
        update(Schedule)
        .where(
            Schedule.enabled.is_(True),
            Schedule.kind == "once",
            Schedule.next_run_at.is_not(None),
            Schedule.next_run_at < threshold,
        )
        .values(next_run_at=None, last_status="missed")
    )
    db.commit()


class _Scheduler(threading.Thread):
    def __init__(self, session_factory: sessionmaker, storage=None):
        super().__init__(name="collector-scheduler", daemon=True)
        self.session_factory = session_factory
        self.storage = storage
        self._stop = threading.Event()
        self._last_alert_scan = 0.0
        self._last_file_scan = 0.0
        # 随机后缀区分同机多进程实例，避免租约归属混淆
        self.owner = f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:6]}"
        # 有界线程池：调度触发的拆分不阻塞扫描，也不无限开线程
        self._split_pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="schedule-split")

    def run(self) -> None:
        logger.info("调度线程已启动")
        while not self._stop.wait(SCAN_INTERVAL):
            db = self.session_factory()
            try:
                from .lease import acquire_lease

                if not acquire_lease(db, "scheduler", self.owner, 120):
                    continue
                housekeeping(db)
                trigger_due_schedules(db, storage=self.storage, session_factory=self.session_factory)
                now = time.time()
                if now - self._last_alert_scan > 60:
                    self._last_alert_scan = now
                    from .alerts import scan_stalled_batches
                    from .workflow import scan_timed_out_runs

                    scan_stalled_batches(db)
                    scan_timed_out_runs(db, self.storage, self.session_factory)
                if now - self._last_file_scan > 10:
                    self._last_file_scan = now
                    from .triggers import scan_file_triggers

                    scan_file_triggers(db, self.storage, self.session_factory)
            except Exception:  # noqa: BLE001
                logger.exception("调度扫描异常")
                try:
                    db.rollback()
                except Exception:  # noqa: BLE001
                    pass
            finally:
                db.close()

    def stop(self) -> None:
        self._stop.set()


def start_scheduler(session_factory: sessionmaker, storage=None) -> _Scheduler:
    global _scheduler
    if _scheduler is not None and _scheduler.is_alive():
        return _scheduler

    db = session_factory()
    try:
        catch_up_missed(db)
    finally:
        db.close()

    _scheduler = _Scheduler(session_factory, storage)
    _scheduler.start()
    return _scheduler


def stop_scheduler() -> None:
    """停止调度线程并释放调度租约，让下一个实例能立即接管。"""
    global _scheduler
    scheduler = _scheduler
    if scheduler is None:
        return
    scheduler.stop()
    _scheduler = None
    try:
        from .lease import release_lease

        db = scheduler.session_factory()
        try:
            release_lease(db, "scheduler", scheduler.owner)
        finally:
            db.close()
    except Exception:  # noqa: BLE001 - 释放失败留给 TTL 过期
        logger.warning("释放调度租约失败，等待 TTL 过期", exc_info=True)
    finally:
        scheduler._split_pool.shutdown(wait=False)


def describe_schedule(schedule: Schedule, target_name: str | None = None) -> dict[str, Any]:
    return {
        "id": schedule.id,
        "task_id": schedule.task_id,
        "workflow_id": schedule.workflow_id,
        "target_name": target_name,
        "kind": schedule.kind,
        "expr": schedule.expr,
        "enabled": schedule.enabled,
        "skip_if_running": schedule.skip_if_running,
        "next_run_at": schedule.next_run_at,
        "last_run_at": schedule.last_run_at,
        "last_batch_id": schedule.last_batch_id,
        "last_status": schedule.last_status,
        "created_at": schedule.created_at,
    }
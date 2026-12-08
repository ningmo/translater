"""加载任务包并执行，CLI 与 Worker 共用这一份逻辑。"""

from __future__ import annotations

import importlib
import inspect
import logging
import sys
import threading
from pathlib import Path
from typing import Any, Callable, Iterator

from .base import Crawler, Transform
from .context import Context
from .errors import FatalError
from .manifest import Manifest, load_manifest


def _module_belongs_to(module: Any, package_dir: Path) -> bool:
    path = getattr(module, "__file__", None)
    if not path:
        return False
    try:
        return Path(path).resolve().is_relative_to(package_dir)
    except OSError:  # pragma: no cover
        return False


def import_entry(package_dir: str | Path, entry: str) -> Any:
    """导入 ``module:Class`` 并实例化。

    会把任务包目录加入 ``sys.path``，因此任务代码可以 import 同包内的模块。
    """
    package_dir = Path(package_dir).resolve()
    if not package_dir.is_dir():
        raise FatalError(f"任务包目录不存在：{package_dir}")

    module_name, _, attr_name = entry.partition(":")
    if not module_name or not attr_name:
        raise FatalError(f"entry 格式错误：{entry}")

    package_path = str(package_dir)
    if package_path not in sys.path:
        sys.path.insert(0, package_path)

    existing = sys.modules.get(module_name)
    if existing is not None and not _module_belongs_to(existing, package_dir):
        # 同名模块属于别的位置（例如平台自身的模块），清掉以加载任务包里的版本
        del sys.modules[module_name]

    try:
        module = importlib.import_module(module_name)
    except ImportError as exc:
        raise FatalError(f"导入任务模块 {module_name} 失败：{exc}") from exc
    if not _module_belongs_to(module, package_dir):
        raise FatalError(
            f"entry 指向的模块 {module_name} 不在任务包目录内"
            f"（实际加载：{getattr(module, '__file__', '未知')}）"
        )

    target = getattr(module, attr_name, None)
    if target is None:
        raise FatalError(f"模块 {module_name} 中不存在 {attr_name}")

    agent = target() if inspect.isclass(target) else target
    return agent


def load_package(package_dir: str | Path) -> tuple[Manifest, Any]:
    """读取 manifest 并实例化任务对象，同时校验类型与实现是否匹配。"""
    package_dir = Path(package_dir)
    manifest = load_manifest(package_dir)
    agent = import_entry(package_dir, manifest.entry)

    if manifest.type == "crawler":
        if not isinstance(agent, Crawler) and not callable(getattr(agent, "run", None)):
            raise FatalError("type=crawler 的任务必须实现 run(ctx, params, checkpoint)")
    elif manifest.type == "transform":
        if not isinstance(agent, Transform) and not callable(getattr(agent, "process", None)):
            raise FatalError("type=transform 的任务必须实现 process(ctx, records, checkpoint)")

    return manifest, agent


def run_crawler(
    agent: Any,
    manifest: Manifest,
    params: dict[str, Any],
    *,
    limit: int | None = None,
    checkpoint: dict[str, Any] | None = None,
    checkpoint_saver: Callable[[dict[str, Any]], None] | None = None,
    progress_cb: Callable[[dict[str, Any]], None] | None = None,
    on_record: Callable[[dict[str, Any]], None] | None = None,
    logger: logging.Logger | None = None,
    cancel_event: threading.Event | None = None,
) -> int:
    """执行采集任务，返回产出记录数。"""
    ctx = Context(
        params,
        logger=logger,
        checkpoint=checkpoint,
        checkpoint_saver=checkpoint_saver,
        progress_cb=progress_cb,
        cancel_event=cancel_event,
        max_results_per_query=manifest.limits.max_results_per_query,
        task_name=manifest.name,
    )

    produced = 0
    for record in agent.run(ctx, params, checkpoint):
        ctx.raise_if_cancelled()
        if not isinstance(record, dict):
            raise FatalError(f"任务产出的记录必须是 dict，实际为 {type(record).__name__}")
        if on_record is not None:
            on_record(record)
        produced += 1
        if produced % 100 == 0:
            ctx.progress(done=produced)
        if limit is not None and produced >= limit:
            break

    ctx.progress(done=produced, force=True)
    return produced


def iter_crawler_records(
    agent: Any,
    manifest: Manifest,
    params: dict[str, Any],
    **kwargs: Any,
) -> Iterator[dict[str, Any]]:
    """不落库地迭代记录，供试运行预览使用。"""
    ctx = Context(
        params,
        max_results_per_query=manifest.limits.max_results_per_query,
        task_name=manifest.name,
        cancel_event=kwargs.pop("cancel_event", None) or threading.Event(),
    )
    yield from agent.run(ctx, params, kwargs.pop("checkpoint", None))
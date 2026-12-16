"""分片执行子进程入口。

由 Worker 以独立进程启动：``python exec_shard.py <job.json>``。
stdout 只输出协议 JSON；任务代码的 print 被重定向到 stderr。
"""

from __future__ import annotations

import json
import logging
import os
import sys
import tempfile
import threading
import time
import traceback
from pathlib import Path
from typing import Any

from collector_core.package import extract_zip, find_manifest
from collector_core.read import iter_source_rows
from collector_core.schema import infer_schema
from collector_core.sinks import create_sink
from collector_sdk import (
    Context,
    FatalError,
    JobCancelled,
    RetryableError,
    TruncatedError,
)
from collector_sdk.manifest import load_manifest
from collector_sdk.runner import import_entry


BATCH_SIZE = 500
FLUSH_SECONDS = 5.0


def _watch_cancel(path: Path, event: threading.Event) -> None:
    while not event.is_set():
        if path.exists():
            event.set()
            return
        time.sleep(0.2)


def _apply_resource_limits() -> None:
    """POSIX 下限制任务子进程的内存与 CPU；Windows 暂不支持，直接跳过。"""
    if os.name != "posix":
        return
    try:
        import resource

        memory_mb = int(os.environ.get("COLLECTOR_TASK_MEMORY_MB", "2048"))
        if memory_mb > 0:
            limit = memory_mb * 1024 * 1024
            resource.setrlimit(resource.RLIMIT_AS, (limit, limit))
        cpu_seconds = int(os.environ.get("COLLECTOR_TASK_CPU_SECONDS", "0"))
        if cpu_seconds > 0:
            resource.setrlimit(resource.RLIMIT_CPU, (cpu_seconds, cpu_seconds))
    except Exception:  # noqa: BLE001 - 限制失败不应阻止任务执行
        logging.getLogger("exec_shard").warning("设置资源限制失败", exc_info=True)


def main(argv: list[str] | None = None) -> int:
    argv = argv or sys.argv
    _apply_resource_limits()
    if len(argv) < 2:
        print("usage: exec_shard.py <job.json>", file=sys.stderr)
        return 2

    job = json.loads(Path(argv[1]).read_text(encoding="utf-8"))
    logging.basicConfig(
        level=logging.INFO,
        stream=sys.stderr,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    protocol_out = sys.stdout
    sys.stdout = sys.stderr  # 任务代码的 print 不得污染协议通道

    def emit(payload: dict[str, Any]) -> None:
        protocol_out.write(json.dumps(payload, ensure_ascii=False, default=str) + "\n")
        protocol_out.flush()

    cancel_file = Path(job["cancel_file"])
    cancel_event = threading.Event()
    threading.Thread(target=_watch_cancel, args=(cancel_file, cancel_event), daemon=True).start()

    emit({"type": "started", "shard_id": job.get("shard_id"), "worker_version": "0.1.0"})

    sink = None
    ctx: Context | None = None
    try:
        with tempfile.TemporaryDirectory(prefix="shard-pkg-") as tmp:
            workdir = Path(tmp)
            extract_zip(job["package_path"], workdir)
            manifest = load_manifest(find_manifest(workdir))
            agent = import_entry(workdir, manifest.entry)
            sink = create_sink(job["sink"])
            is_transform = manifest.type == "transform"

            state: dict[str, Any] = {
                "schema": None,
                "buffer": [],
                "last_flush": time.monotonic(),
                "last_emit": 0.0,
                "input_count": 0,
            }

            def emit_progress(force: bool = False) -> None:
                now = time.monotonic()
                if not force and now - state["last_emit"] < 1.0:
                    return
                state["last_emit"] = now
                emit(
                    {
                        "type": "progress",
                        "done": ctx.records_yielded if ctx else 0,
                        "total": ctx.estimated_total if ctx else None,
                        "checkpoint": ctx.checkpoint if ctx else {},
                    }
                )

            def flush(force_emit: bool = False) -> None:
                buffer = state["buffer"]
                if not buffer:
                    if force_emit:
                        emit_progress(force=True)
                    return
                if state["schema"] is None:
                    state["schema"] = infer_schema(
                        buffer,
                        primary_key=(job["sink"].get("primary_key") or []),
                    )
                    sink.ensure_schema(state["schema"])
                    emit({"type": "schema", "schema_def": state["schema"].to_dict()})
                sink.write(buffer, state["schema"])
                buffer.clear()
                if is_transform and ctx is not None:
                    # 输出已落库后再推进转换进度（输入行偏移）
                    ctx.checkpoint = {"input_offset": state["input_count"]}
                state["last_flush"] = time.monotonic()
                emit_progress(force=force_emit)

            def on_checkpoint(data: dict[str, Any]) -> None:
                flush()  # 先落库，再推进游标
                if ctx is not None:
                    ctx.checkpoint = dict(data)
                emit_progress(force=True)

            checkpoint = job.get("checkpoint") or {}
            ctx = Context(
                job.get("params") or {},
                checkpoint=checkpoint,
                checkpoint_saver=on_checkpoint,
                cancel_event=cancel_event,
                max_results_per_query=(job.get("limits") or {}).get("max_results_per_query"),
                task_name=manifest.name,
            )
            if checkpoint.get("total"):
                ctx.estimated_total = checkpoint["total"]

            if is_transform:
                # 续跑时输入偏移作为 input_count 初值，保证 checkpoint 与
                # 已写入行数保持一致（否则中断后 offset 会回退重复写入）
                offset = int((checkpoint or {}).get("input_offset") or 0)
                state["input_count"] = offset
                records_in = _counting(_iter_input(job, offset), state)
                iterator = agent.process(ctx, records_in, dict(checkpoint))
            else:
                iterator = agent.run(ctx, job.get("params") or {}, dict(checkpoint))

            try:
                for record in iterator:
                    ctx.raise_if_cancelled()
                    if not isinstance(record, dict):
                        raise FatalError(f"记录必须是 dict，实际为 {type(record).__name__}")
                    state["buffer"].append(record)
                    ctx.records_yielded += 1
                    if len(state["buffer"]) >= BATCH_SIZE:
                        flush()
                    elif time.monotonic() - state["last_flush"] >= FLUSH_SECONDS:
                        flush()

                flush(force_emit=True)
                emit(
                    {
                        "type": "done",
                        "records": ctx.records_yielded,
                        "checkpoint": ctx.checkpoint,
                        "schema_def": state["schema"].to_dict() if state["schema"] else None,
                    }
                )
                return 0
            except JobCancelled:
                _best_effort(flush)
                emit(
                    {
                        "type": "cancelled",
                        "records": ctx.records_yielded,
                        "checkpoint": ctx.checkpoint,
                        "schema_def": state["schema"].to_dict() if state["schema"] else None,
                    }
                )
                return 0
            except TruncatedError as exc:
                _best_effort(flush)
                emit(_error_event("truncated", exc, ctx, state))
                return 3
            except RetryableError as exc:
                _best_effort(flush)
                emit(_error_event("retryable", exc, ctx, state))
                return 3
            except Exception as exc:  # noqa: BLE001 - 任务代码可能抛出任意异常
                _best_effort(flush)
                emit(_error_event("fatal", exc, ctx, state, traceback.format_exc()))
                return 1
    except Exception as exc:  # noqa: BLE001 - 准备阶段（解包/依赖/建表）失败
        emit(
            {
                "type": "error",
                "error_type": "fatal",
                "message": f"{exc.__class__.__name__}: {exc}",
                "traceback": traceback.format_exc(),
                "records": ctx.records_yielded if ctx else 0,
                "checkpoint": ctx.checkpoint if ctx else {},
            }
        )
        return 1
    finally:
        if sink is not None:
            try:
                sink.close()
            except Exception:  # noqa: BLE001
                pass


def _iter_input(job: dict[str, Any], offset: int = 0):
    spec = job.get("input") or {}
    if not spec:
        raise FatalError("转换任务缺少输入配置")
    rows = iter_source_rows(
        spec.get("kind") or "sql",
        url=spec.get("url") or "",
        directory=spec.get("directory"),
        table=spec.get("table") or "",
        batch_id=spec.get("batch_id"),
    )
    for index, row in enumerate(rows):
        if index < offset:
            continue
        yield row


def _counting(records, state: dict[str, Any]):
    for row in records:
        state["input_count"] += 1
        yield row


def _best_effort(flush) -> None:  # noqa: ANN001
    try:
        flush(force_emit=True)
    except Exception:  # noqa: BLE001
        logging.getLogger("exec_shard").exception("收尾写入失败")


def _error_event(
    error_type: str,
    exc: BaseException,
    ctx: Context | None,
    state: dict[str, Any],
    trace: str | None = None,
) -> dict[str, Any]:
    return {
        "type": "error",
        "error_type": error_type,
        "message": f"{exc.__class__.__name__}: {exc}",
        "traceback": trace or traceback.format_exc(),
        "records": ctx.records_yielded if ctx else 0,
        "checkpoint": ctx.checkpoint if ctx else {},
        "schema_def": state["schema"].to_dict() if state.get("schema") else None,
    }


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
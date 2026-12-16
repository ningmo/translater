"""在独立子进程中执行一个分片，并负责心跳、进度与结果上报。"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import queue
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from collections import deque
from pathlib import Path
from typing import Any

from .api_client import ApiClient, ApiError
from .config import WorkerConfig
from .venv_manager import VenvError, ensure_venv

PROTOCOL_GRACE = 20.0


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _ensure_package(client: ApiClient, config: WorkerConfig, package: dict[str, Any]) -> Path:
    checksum = package["checksum"]
    zip_path = config.packages_dir / f"{checksum[:16]}.zip"
    if zip_path.exists() and _sha256(zip_path) == checksum:
        return zip_path
    return client.download(package["download_url"], zip_path, expected_sha256=checksum)


def _drain(events: queue.Queue, handle_out, handle_err) -> None:  # noqa: ANN001
    while True:
        try:
            kind, line = events.get_nowait()
        except queue.Empty:
            return
        if kind == "out" and line:
            handle_out(line)
        elif kind == "err" and line:
            handle_err(line)


def run_shard(
    job: dict[str, Any],
    client: ApiClient,
    config: WorkerConfig,
    worker_id: str,
    stop_event: threading.Event,
) -> None:
    shard_id = job["shard_id"]
    logger = logging.getLogger(f"shard.{shard_id}")
    workdir = Path(tempfile.mkdtemp(prefix=f"shard-{shard_id}-", dir=str(config.work_dir)))
    cancel_file = workdir / "cancel"
    proc: subprocess.Popen | None = None
    log_lines: deque[str] = deque(maxlen=500)
    log_path = workdir / "child.log"
    log_handle = log_path.open("w", encoding="utf-8", errors="replace")
    schema_def: dict[str, Any] | None = None
    heartbeat_stop = threading.Event()
    heartbeat_started = threading.Event()
    state: dict[str, Any] = {"final": None, "cancel": None}
    events: queue.Queue = queue.Queue()

    def heartbeat_loop() -> None:
        heartbeat_started.set()
        while not heartbeat_stop.wait(20):
            try:
                if client.shard_heartbeat(shard_id, worker_id):
                    if state["cancel"] is None:
                        state["cancel"] = "api"
                    cancel_file.touch()
            except ApiError as exc:
                logger.debug("分片心跳失败：%s", exc)

    def handle_out(line: str) -> None:
        nonlocal schema_def
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            log_lines.append(line)
            return

        etype = event.get("type")
        if event.get("schema_def"):
            schema_def = event["schema_def"]

        if etype == "progress":
            try:
                if client.progress(
                    shard_id,
                    worker_id=worker_id,
                    done=int(event.get("done") or 0),
                    total=event.get("total"),
                    checkpoint=event.get("checkpoint"),
                ):
                    if state["cancel"] is None:
                        state["cancel"] = "api"
                    cancel_file.touch()
            except ApiError as exc:
                logger.warning("上报进度失败：%s", exc)
        elif etype == "schema":
            schema_def = event.get("schema_def")
        elif etype == "log":
            log_lines.append(f"[{event.get('level')}] {event.get('message')}")
        elif etype == "done":
            state["final"] = {
                "status": "success",
                "records": int(event.get("records") or 0),
                "checkpoint": event.get("checkpoint") or {},
                "error_type": None,
                "error_message": None,
                "traceback": None,
            }
        elif etype == "cancelled":
            state["final"] = {
                "status": "cancelled",
                "records": int(event.get("records") or 0),
                "checkpoint": event.get("checkpoint") or {},
                "error_type": None,
                "error_message": None,
                "traceback": None,
            }
        elif etype == "error":
            state["final"] = {
                "status": "failed",
                "records": int(event.get("records") or 0),
                "checkpoint": event.get("checkpoint") or {},
                "error_type": event.get("error_type") or "fatal",
                "error_message": event.get("message"),
                "traceback": event.get("traceback"),
            }

    def handle_err(line: str) -> None:
        log_lines.append(line)
        try:
            log_handle.write(line + "\n")
        except OSError:
            pass

    try:
        # ---------- 准备阶段：包下载 + 任务文件（失败也要上报 /finish） ----------
        try:
            zip_path = _ensure_package(client, config, job["package"])
            payload = {**job, "package_path": str(zip_path), "cancel_file": str(cancel_file)}
            job_path = workdir / "job.json"
            job_path.write_text(json.dumps(payload, ensure_ascii=False, default=str), encoding="utf-8")
            try:
                os.chmod(job_path, 0o600)
            except OSError:
                pass
        except (VenvError, ApiError, OSError) as exc:
            logger.exception("分片准备失败")
            state["final"] = {
                "status": "failed",
                "records": 0,
                "checkpoint": job.get("checkpoint") or {},
                "error_type": "fatal",
                "error_message": f"分片准备失败：{exc}",
                "traceback": None,
            }

        if state["final"] is None:
            # 心跳要在 ensure_venv 之前就绪：venv 创建可能长达数分钟，期间必须续租
            threading.Thread(target=heartbeat_loop, daemon=True).start()

            # ---------- venv 构建 + 子进程启动，失败同样上报 /finish ----------
            try:
                python = sys.executable
                if config.isolate:
                    python = ensure_venv(zip_path, job["package"]["checksum"], config.venvs_dir) or sys.executable

                script = Path(__file__).with_name("exec_shard.py")
                env = os.environ.copy()
                env["PYTHONIOENCODING"] = "utf-8"
                env["PYTHONUTF8"] = "1"
                proc = subprocess.Popen(
                    [python, str(script), str(job_path)],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    cwd=str(workdir),
                    env=env,
                    bufsize=1,
                )
            except (VenvError, ApiError, OSError) as exc:
                logger.exception("分片启动失败")
                state["final"] = {
                    "status": "failed",
                    "records": 0,
                    "checkpoint": job.get("checkpoint") or {},
                    "error_type": "fatal",
                    "error_message": f"分片启动失败：{exc}",
                    "traceback": None,
                }

        if state["final"] is None:
            heartbeat_started.wait(timeout=5.0)

        if proc is not None:
            def pump(stream, kind: str) -> None:  # noqa: ANN001
                try:
                    for line in stream:
                        events.put((kind, line.rstrip("\n")))
                finally:
                    try:
                        stream.close()
                    except OSError:
                        pass

            threading.Thread(target=pump, args=(proc.stdout, "out"), daemon=True).start()
            threading.Thread(target=pump, args=(proc.stderr, "err"), daemon=True).start()

        returncode: int | None = None
        if proc is not None:
            deadline = time.monotonic() + max(30, int(job.get("timeout_s") or 3600))
            cancel_at: float | None = None
            exited_at: float | None = None

            while True:
                try:
                    kind, line = events.get(timeout=0.5)
                except queue.Empty:
                    kind, line = None, None

                if kind == "out" and line is not None:
                    handle_out(line)
                elif kind == "err" and line is not None:
                    handle_err(line)

                now = time.monotonic()

                if state["cancel"] is None and stop_event.is_set():
                    state["cancel"] = "stop"
                    cancel_file.touch()
                if state["cancel"] is None and now > deadline:
                    state["cancel"] = "timeout"
                    cancel_file.touch()

                if state["cancel"] in ("api", "stop", "timeout") and proc.poll() is None:
                    if cancel_at is None:
                        cancel_at = now
                    elif now - cancel_at > PROTOCOL_GRACE:
                        logger.warning("分片 %s 未响应取消，强制结束", shard_id)
                        proc.kill()

                if proc.poll() is not None:
                    if exited_at is None:
                        exited_at = now
                    elif now - exited_at > 1.0:
                        _drain(events, handle_out, handle_err)
                        break

            try:
                returncode = proc.wait(timeout=10)
            except subprocess.TimeoutExpired:  # pragma: no cover
                proc.kill()
                returncode = proc.wait()

        heartbeat_stop.set()
        final = state["final"]
        tail = "\n".join(log_lines)[-4000:]

        full_log = ""
        try:
            log_handle.flush()
            size = log_path.stat().st_size
            with log_path.open("r", encoding="utf-8", errors="replace") as handle:
                if size > 512 * 1024:
                    handle.seek(size - 512 * 1024)
                full_log = handle.read()
        except OSError:
            full_log = tail

        if final is None:
            if state["cancel"] == "api":
                final = {
                    "status": "cancelled",
                    "records": 0,
                    "checkpoint": job.get("checkpoint") or {},
                    "error_type": None,
                    "error_message": None,
                    "traceback": None,
                }
            elif state["cancel"] in ("stop", "timeout"):
                final = {
                    "status": "failed",
                    "records": 0,
                    "checkpoint": job.get("checkpoint") or {},
                    "error_type": "retryable",
                    "error_message": "Worker 停止或执行超时，分片已中断",
                    "traceback": tail,
                }
            else:
                final = {
                    "status": "failed",
                    "records": 0,
                    "checkpoint": job.get("checkpoint") or {},
                    "error_type": "fatal",
                    "error_message": f"执行进程异常退出（exit={returncode}）",
                    "traceback": tail,
                }
        elif final["status"] == "cancelled" and state["cancel"] in ("stop", "timeout"):
            final = {
                **final,
                "status": "failed",
                "error_type": "retryable",
                "error_message": "Worker 停止或执行超时，分片重新排队",
            }

        archive_path = config.logs_dir / f"shard-{shard_id}-attempt-{job.get('attempt', 0)}.log"
        try:
            archive_path.write_text("\n".join(log_lines), encoding="utf-8")
        except OSError:
            pass

        _report(
            client,
            shard_id,
            {
                "worker_id": worker_id,
                "attempt": job.get("attempt"),
                **final,
                "schema_def": schema_def,
                "log_tail": tail,
                "log_text": full_log[-512 * 1024 :],
            },
            logger,
        )
    finally:
        # 无论准备/启动/执行哪一步失败，都要停止心跳、关闭日志并清理工作目录
        heartbeat_stop.set()
        try:
            log_handle.close()
        except OSError:
            pass
        shutil.rmtree(workdir, ignore_errors=True)


def _report(client: ApiClient, shard_id: int, payload: dict[str, Any], logger: logging.Logger) -> None:
    try:
        client.finish(shard_id, payload)
        logger.info(
            "分片 %s 结束：status=%s records=%s",
            shard_id,
            payload.get("status"),
            payload.get("records"),
        )
    except ApiError as exc:
        logger.error("上报分片结果失败：%s", exc)

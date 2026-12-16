"""调用任务代码 count() 的探测封装（独立子进程 + 结果缓存）。"""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

# 子进程环境里剔除的敏感/平台变量前缀与键名
STRIPPED_PREFIXES = ("COLLECTOR_", "AWS_")
STRIPPED_KEYS = {
    "DATABASE_URL",
    "REDIS_URL",
    "SECRET_KEY",
    "COLLECTOR_SECRET_KEY",
    "HTTP_PROXY",
    "HTTPS_PROXY",
}


def safe_env() -> dict[str, str]:
    """裁剪后的子进程环境：保留系统 PATH 等基础变量，剔除平台凭据。"""
    env: dict[str, str] = {}
    for key, value in os.environ.items():
        upper = key.upper()
        if upper in STRIPPED_KEYS or any(upper.startswith(prefix) for prefix in STRIPPED_PREFIXES):
            continue
        env[key] = value
    return env


class CountProbe:
    """同一批次内缓存探测结果；任务未实现 count 时后续直接跳过。"""

    def __init__(self, zip_path: Path, *, timeout: float = 30.0):
        self.zip_path = zip_path
        self.timeout = timeout
        self.cache: dict[str, int] = {}
        self.failed: set[str] = set()
        self.unsupported = False
        self.calls = 0

    def __call__(self, params: dict[str, Any]) -> int | None:
        if self.unsupported:
            return None
        key = json.dumps(params, sort_keys=True, ensure_ascii=False, default=str)
        if key in self.cache:
            return self.cache[key]
        if key in self.failed:
            return None

        self.calls += 1
        try:
            supported, count = probe_count(self.zip_path, params, timeout=self.timeout)
        except Exception as exc:  # noqa: BLE001 - 探测失败不应中断拆分
            logger.warning("count 探测异常：%s", exc)
            # 超时或单次异常视为临时失败：返回 None 但不置 unsupported，
            # 下一个条件仍可尝试探测。
            self.failed.add(key)
            return None

        if not supported:
            self.unsupported = True
            return None
        if count is None:
            self.failed.add(key)
            return None
        self.cache[key] = count
        return count


def probe_count(
    zip_path: Path,
    params: dict[str, Any],
    *,
    timeout: float = 30.0,
) -> tuple[bool, int | None]:
    with tempfile.TemporaryDirectory(prefix="probe-api-") as tmp:
        job_path = Path(tmp) / "job.json"
        out_path = Path(tmp) / "out.json"
        job_path.write_text(
            json.dumps({"zip": str(zip_path), "params": params}, ensure_ascii=False, default=str),
            encoding="utf-8",
        )
        try:
            subprocess.run(
                [sys.executable, "-m", "collector_core.probe", str(job_path), str(out_path)],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=timeout,
                env=safe_env(),
            )
        except subprocess.TimeoutExpired:
            logger.warning("count 探测超时（%ss）", timeout)
            return False, None

        if not out_path.exists():
            return False, None
        try:
            data = json.loads(out_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            return False, None

        if not data.get("supported"):
            return False, None
        count = data.get("count")
        if count is None:
            return True, None
        try:
            return True, int(count)
        except (TypeError, ValueError):
            return False, None

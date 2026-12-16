"""调用独立进程试运行任务包，返回样例与推断 schema。"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

from ..models import TaskPackage
from ..storage import Storage, key_from_uri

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


class TrialError(RuntimeError):
    pass


def run_trial(
    package: TaskPackage,
    storage: Storage,
    params: dict[str, Any],
    *,
    limit: int = 10,
    timeout: float = 90.0,
) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="trial-api-") as tmp:
        workdir = Path(tmp)
        zip_path = workdir / "package.zip"
        with storage.open(key_from_uri(package.file_uri)) as source, zip_path.open("wb") as target:
            shutil.copyfileobj(source, target)

        job_path = workdir / "job.json"
        out_path = workdir / "out.json"
        job_path.write_text(
            json.dumps({"zip": str(zip_path), "params": params, "limit": limit}, ensure_ascii=False),
            encoding="utf-8",
        )

        try:
            completed = subprocess.run(
                [sys.executable, "-m", "collector_core.trial", str(job_path), str(out_path)],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=timeout,
                env=safe_env(),
            )
        except subprocess.TimeoutExpired as exc:
            raise TrialError(f"试运行超时（{int(timeout)}s）") from exc

        if not out_path.exists():
            message = (completed.stderr or completed.stdout or "").strip()[-2000:]
            raise TrialError(f"试运行失败：{message}")

        result = json.loads(out_path.read_text(encoding="utf-8"))
        if "error" in result:
            raise TrialError(
                f"{result['error']}\n{(result.get('traceback') or '')[-1500:]}"
            )
        return result
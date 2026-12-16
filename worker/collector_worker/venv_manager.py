"""按任务包依赖创建并缓存独立虚拟环境。"""

from __future__ import annotations

import filelock
import os
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]


class VenvError(RuntimeError):
    pass


def read_requirements(zip_path: Path) -> str:
    with zipfile.ZipFile(zip_path) as archive:
        for name in archive.namelist():
            if name == "requirements.txt" or name.endswith("/requirements.txt"):
                if name.count("/") <= 1:
                    return archive.read(name).decode("utf-8", errors="replace")
    return ""


def venv_python(venv_dir: Path) -> Path:
    if os.name == "nt":
        return venv_dir / "Scripts" / "python.exe"
    return venv_dir / "bin" / "python"


def ensure_venv(
    zip_path: Path,
    checksum: str,
    venvs_dir: Path,
    *,
    timeout: float = 900.0,
) -> str | None:
    """requirements.txt 为空时返回 None，表示可用 Worker 自身解释器。

    同一 checksum 只允许一个进程创建：文件锁串行化，锁内直接构建到目标
    目录并在锁内写入 .ready 标记。构建失败时清理半成品目录，等待锁超时
    包装为 VenvError。
    """
    requirements = read_requirements(zip_path)
    if not requirements.strip():
        return None

    venv_dir = venvs_dir / checksum[:16]
    python = venv_python(venv_dir)
    marker = venv_dir / ".ready"
    if marker.exists() and python.exists():
        return str(python)

    venvs_dir.mkdir(parents=True, exist_ok=True)
    lock_path = venvs_dir / f".{checksum[:16]}.lock"
    try:
        lock = filelock.FileLock(str(lock_path), timeout=timeout)
    except filelock.Timeout as exc:
        raise VenvError("等待任务环境锁超时") from exc
    try:
        with lock:
            # 锁内再检查一次：等锁期间可能已被其他进程建好
            if marker.exists() and python.exists():
                return str(python)

            try:
                # 直接构建到目标目录：Windows 下 os.replace 无法替换非空目录，
                # 且 venv 不能跨卷移动；失败时由 except 分支清理半成品。
                shutil.rmtree(venv_dir, ignore_errors=True)
                venv_dir.mkdir(parents=True)
                subprocess.run(
                    [sys.executable, "-m", "venv", str(venv_dir)],
                    check=True,
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    timeout=timeout,
                )
                venv_py = venv_python(venv_dir)
                requirements_file = venv_dir / "requirements.txt"
                requirements_file.write_text(requirements, encoding="utf-8")
                pip = [str(venv_py), "-m", "pip", "install", "-q", "--disable-pip-version-check"]
                subprocess.run(
                    pip + ["-r", str(requirements_file)],
                    check=True,
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    timeout=timeout,
                )
                subprocess.run(
                    pip + [str(REPO_ROOT / "sdk"), str(REPO_ROOT / "core")],
                    check=True,
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    timeout=timeout,
                )
                if not venv_py.exists():
                    raise VenvError("任务环境解释器缺失")
                marker.write_text("ok", encoding="utf-8")
            except subprocess.CalledProcessError as exc:
                shutil.rmtree(venv_dir, ignore_errors=True)
                stderr = (exc.stderr or "")[-2000:]
                raise VenvError(f"创建任务环境失败：{exc.cmd}\n{stderr}") from exc
            except subprocess.TimeoutExpired as exc:
                shutil.rmtree(venv_dir, ignore_errors=True)
                raise VenvError("创建任务环境超时") from exc
    except filelock.Timeout as exc:
        raise VenvError("等待任务环境锁超时") from exc

    return str(python)

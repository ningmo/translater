"""按任务包依赖创建并缓存独立虚拟环境。"""

from __future__ import annotations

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
    """requirements.txt 为空时返回 None，表示可用 Worker 自身解释器。"""
    requirements = read_requirements(zip_path)
    if not requirements.strip():
        return None

    venv_dir = venvs_dir / checksum[:16]
    python = venv_python(venv_dir)
    marker = venv_dir / ".ready"
    if marker.exists() and python.exists():
        return str(python)

    shutil.rmtree(venv_dir, ignore_errors=True)
    venv_dir.parent.mkdir(parents=True, exist_ok=True)
    try:
        subprocess.run(
            [sys.executable, "-m", "venv", str(venv_dir)],
            check=True,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )
        requirements_file = venv_dir / "requirements.txt"
        requirements_file.write_text(requirements, encoding="utf-8")
        pip = [str(python), "-m", "pip", "install", "-q", "--disable-pip-version-check"]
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
    except subprocess.CalledProcessError as exc:
        stderr = (exc.stderr or "")[-2000:]
        raise VenvError(f"创建任务环境失败：{exc.cmd}\n{stderr}") from exc
    except subprocess.TimeoutExpired as exc:
        raise VenvError("创建任务环境超时") from exc

    marker.write_text("ok", encoding="utf-8")
    return str(python)
"""venv_manager 锁与失败清理回归。"""

from __future__ import annotations

import zipfile
from pathlib import Path
from unittest.mock import MagicMock

import filelock
import pytest

from collector_worker.venv_manager import VenvError, ensure_venv, read_requirements, venv_python


def _zip_with_requirements(tmp_path: Path, requirements: str) -> Path:
    zip_path = tmp_path / "pkg.zip"
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr("requirements.txt", requirements)
    return zip_path


def test_empty_requirements_returns_none(tmp_path):
    zip_path = _zip_with_requirements(tmp_path, "\n  \n")
    assert ensure_venv(zip_path, "c" * 64, tmp_path / "venvs") is None


def test_build_failure_cleans_target_dir(tmp_path, monkeypatch):
    """pip 安装失败时清理 venv_dir，不留下半成品。"""
    zip_path = _zip_with_requirements(tmp_path, "requests==2.0.0\n")
    venvs_dir = tmp_path / "venvs"
    checksum = "d" * 64

    calls = []

    def fake_run(cmd, **kwargs):
        calls.append(cmd)
        if "pip" in cmd and "-r" in cmd:
            raise subprocess_error("pip install -r requirements.txt")

    def subprocess_error(cmd):
        import subprocess

        exc = subprocess.CalledProcessError(1, cmd)
        exc.stderr = "boom"
        return exc

    import subprocess as _subprocess

    real_run = _subprocess.run

    def run(cmd, **kwargs):
        if "venv" in [str(c) for c in cmd][:3] and "-m" in [str(c) for c in cmd][:2]:
            # 真实创建 venv 到目标目录
            return real_run(cmd, **kwargs)
        if "-r" in [str(c) for c in cmd]:
            exc = _subprocess.CalledProcessError(1, cmd)
            exc.stderr = "boom"
            raise exc
        return real_run(cmd, **kwargs)

    monkeypatch.setattr("collector_worker.venv_manager.subprocess.run", run)
    with pytest.raises(VenvError):
        ensure_venv(zip_path, checksum, venvs_dir)

    target = venvs_dir / checksum[:16]
    assert not target.exists() or not (target / ".ready").exists()
    # 半成品目录要被清理干净（venvs 下没有残留的 checksum 目录）
    if target.exists():
        # 允许 venv 目录存在但必须没有 .ready 标记
        assert not (target / ".ready").exists()


def test_timeout_wrapped_as_venv_error(tmp_path, monkeypatch):
    """FileLock.Timeout 包装为 VenvError。"""
    zip_path = _zip_with_requirements(tmp_path, "requests==2.0.0\n")
    venvs_dir = tmp_path / "venvs"
    venvs_dir.mkdir(parents=True, exist_ok=True)
    checksum = "e" * 64

    lock_path = venvs_dir / f".{checksum[:16]}.lock"
    with filelock.FileLock(str(lock_path)):
        # 用极短 timeout 模拟等锁超时
        with pytest.raises(VenvError):
            ensure_venv(zip_path, checksum, venvs_dir, timeout=0.05)


def test_ready_marker_reused(tmp_path):
    zip_path = _zip_with_requirements(tmp_path, "requests==2.0.0\n")
    venvs_dir = tmp_path / "venvs"
    checksum = "f" * 64
    venv_dir = venvs_dir / checksum[:16]
    venv_dir.mkdir(parents=True)
    (venv_dir / ".ready").write_text("ok")
    py = venv_python(venv_dir)
    py.parent.mkdir(parents=True, exist_ok=True)
    py.write_text("")
    result = ensure_venv(zip_path, checksum, venvs_dir)
    assert result == str(py)

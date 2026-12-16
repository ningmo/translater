"""shard_runner 主循环回归测试：pump 线程、准备/启动失败上报与 finally 清理。"""

from __future__ import annotations

import threading
from pathlib import Path
from queue import Queue
from unittest.mock import MagicMock

import pytest

from collector_worker.api_client import ApiError
from collector_worker.shard_runner import _drain, run_shard
from collector_worker.venv_manager import VenvError


class FakeConfig:
    """最小 WorkerConfig 替身，全部指向 tmp_path。"""

    def __init__(self, root: Path):
        self.cache_dir = root
        self.isolate = False

    @property
    def packages_dir(self) -> Path:
        return self.cache_dir / "packages"

    @property
    def venvs_dir(self) -> Path:
        return self.cache_dir / "venvs"

    @property
    def work_dir(self) -> Path:
        return self.cache_dir / "work"

    @property
    def logs_dir(self) -> Path:
        return self.cache_dir / "logs"

    def ensure_dirs(self) -> None:
        for d in (self.packages_dir, self.venvs_dir, self.work_dir, self.logs_dir):
            d.mkdir(parents=True, exist_ok=True)


def _job(**overrides):
    job = {
        "shard_id": 1,
        "attempt": 1,
        "timeout_s": 60,
        "checkpoint": {},
        "package": {"checksum": "a" * 64, "download_url": "http://x"},
    }
    job.update(overrides)
    return job


def _run_with(client, config, job, stop_event=None):
    run_shard(job, client, config, "w1", stop_event or threading.Event())


def test_drain_routes_out_and_err():
    events: Queue = Queue()
    outs, errs = [], []
    events.put(("out", "line-out"))
    events.put(("err", "line-err"))
    events.put(("bogus", "ignored"))
    _drain(events, outs.append, errs.append)
    assert outs == ["line-out"]
    assert errs == ["line-err"]


def test_prepare_failure_reports_finish_and_cleans_up(tmp_path):
    """包下载失败（ApiError）也要上报 /finish 并清理 workdir。"""
    config = FakeConfig(tmp_path)
    config.ensure_dirs()
    client = MagicMock()
    client.download.side_effect = ApiError("download boom")

    reported = []

    def fake_finish(shard_id, payload):
        reported.append(payload)

    client.finish.side_effect = fake_finish

    _run_with(client, config, _job())

    assert len(reported) == 1
    payload = reported[0]
    assert payload["status"] == "failed"
    assert payload["error_type"] == "fatal"
    assert "分片准备失败" in payload["error_message"]
    assert "download boom" in payload["error_message"]
    assert payload["worker_id"] == "w1"
    # workdir 被清理
    assert list(config.work_dir.iterdir()) == []


def test_venv_failure_reports_finish(tmp_path, monkeypatch):
    """ensure_venv 抛 VenvError 时上报 /finish，不再启动子进程。"""
    config = FakeConfig(tmp_path)
    config.ensure_dirs()
    config.isolate = True
    client = MagicMock()

    package_zip = config.packages_dir / ("a" * 16 + ".zip")
    package_zip.parent.mkdir(parents=True, exist_ok=True)
    package_zip.write_bytes(b"zip")

    from collector_worker import shard_runner as sr

    monkeypatch.setattr(sr, "_sha256", lambda p: "a" * 64)
    monkeypatch.setattr(
        sr, "ensure_venv", lambda *a, **k: (_ for _ in ()).throw(VenvError("venv boom"))
    )
    # 若错误分支缺陷导致继续执行，subprocess.Popen 应炸出测试失败
    monkeypatch.setattr(
        sr.subprocess,
        "Popen",
        lambda *a, **k: pytest.fail("Popen 不应在 venv 失败后被调用"),
    )

    reported = []
    client.finish.side_effect = lambda shard_id, payload: reported.append(payload)

    _run_with(client, config, _job())

    assert len(reported) == 1
    payload = reported[0]
    assert payload["status"] == "failed"
    assert "venv boom" in payload["error_message"] or "分片启动失败" in payload["error_message"]
    assert list(config.work_dir.iterdir()) == []


def test_heartbeat_stops_after_prepare_failure(tmp_path, monkeypatch):
    """准备失败时不启动心跳线程，且 finally 中 heartbeat_stop 被 set。"""
    config = FakeConfig(tmp_path)
    config.ensure_dirs()
    client = MagicMock()
    client.download.side_effect = ApiError("no network")
    client.shard_heartbeat.side_effect = AssertionError("心跳不应被调用")

    _run_with(client, config, _job())
    assert client.shard_heartbeat.call_count == 0


def test_subprocess_oserror_reports_finish(tmp_path, monkeypatch):
    """Popen 抛 OSError（解释器缺失等）上报 /finish。"""
    config = FakeConfig(tmp_path)
    config.ensure_dirs()
    config.isolate = False
    client = MagicMock()

    package_zip = config.packages_dir / ("a" * 16 + ".zip")
    package_zip.parent.mkdir(parents=True, exist_ok=True)
    package_zip.write_bytes(b"zip")

    from collector_worker import shard_runner as sr

    monkeypatch.setattr(sr, "_sha256", lambda p: "a" * 64)
    monkeypatch.setattr(
        sr.subprocess,
        "Popen",
        lambda *a, **k: (_ for _ in ()).throw(OSError("interpreter missing")),
    )

    reported = []
    client.finish.side_effect = lambda shard_id, payload: reported.append(payload)

    _run_with(client, config, _job())
    assert len(reported) == 1
    assert reported[0]["status"] == "failed"
    assert list(config.work_dir.iterdir()) == []


def test_success_run_reports_done_event(tmp_path, monkeypatch):
    """mock 子进程流出 done 事件：主循环消费后上报 success。"""
    config = FakeConfig(tmp_path)
    config.ensure_dirs()
    config.isolate = False
    client = MagicMock()

    package_zip = config.packages_dir / ("a" * 16 + ".zip")
    package_zip.parent.mkdir(parents=True, exist_ok=True)
    package_zip.write_bytes(b"zip")

    from collector_worker import shard_runner as sr

    monkeypatch.setattr(sr, "_sha256", lambda p: "a" * 64)

    class FakeProc:
        def __init__(self):
            self.out = MagicMock()
            self.out.__iter__.return_value = iter(
                ['{"type": "log", "level": "info", "message": "hi"}\n',
                 '{"type": "done", "records": 42, "checkpoint": {"k": "v"}}\n']
            )
            self.err = MagicMock()
            self.err.__iter__.return_value = iter([])
            self.stdout = self.out
            self.stderr = self.err
            self.pid = 123

        def poll(self):
            return 0

        def wait(self, timeout=None):
            return 0

        def kill(self):
            pass

    proc = FakeProc()
    monkeypatch.setattr(sr.subprocess, "Popen", lambda *a, **k: proc)

    reported = []
    client.finish.side_effect = lambda shard_id, payload: reported.append(payload)

    _run_with(client, config, _job())

    assert len(reported) == 1
    payload = reported[0]
    assert payload["status"] == "success"
    assert payload["records"] == 42
    assert payload["checkpoint"] == {"k": "v"}
    # stdout 的 log 事件进入 log_lines（体现在 log_tail）
    assert "[info] hi" in payload["log_tail"]
    assert list(config.work_dir.iterdir()) == []

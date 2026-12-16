"""与平台 API 通信的最小客户端。"""

from __future__ import annotations

import hashlib
import os
import threading
import time
import uuid
from pathlib import Path
from typing import Any

import requests

from . import __version__


class ApiError(RuntimeError):
    pass


class ApiClient:
    def __init__(self, base_url: str, *, timeout: float = 30.0, token: str = ""):
        self.base = base_url.rstrip("/")
        self.timeout = timeout
        self.token = token
        self._local = threading.local()

    @property
    def session(self) -> requests.Session:
        """每个线程一个 Session，避免多线程共享连接池的竞态。"""
        session = getattr(self._local, "session", None)
        if session is None:
            session = requests.Session()
            session.headers.update(
                {"User-Agent": f"collector-worker/{__version__}", "Accept": "application/json"}
            )
            if self.token:
                session.headers["X-API-Token"] = self.token
            self._local.session = session
        return session

    # ------------------------------------------------------------------ HTTP

    def _url(self, path: str) -> str:
        if path.startswith("http://") or path.startswith("https://"):
            return path
        return f"{self.base}{path if path.startswith('/') else '/' + path}"

    def _request(self, method: str, path: str, *, retries: int = 2, **kwargs: Any) -> Any:
        kwargs.setdefault("timeout", self.timeout)
        last_error: Exception | None = None
        for attempt in range(retries + 1):
            try:
                response = self.session.request(method, self._url(path), **kwargs)
                if response.status_code >= 400:
                    raise ApiError(f"{method} {path} -> {response.status_code}: {response.text[:500]}")
                if not response.content:
                    return None
                return response.json()
            except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as exc:
                last_error = exc
                if attempt >= retries:
                    break
                time.sleep(1 + attempt)
        raise ApiError(f"{method} {path} 连接失败：{last_error}")

    # ------------------------------------------------------------------ 协议

    def register(self, *, worker_id: str | None, hostname: str, platform: str, tags: list[str], slots: int) -> dict:
        return self._request(
            "POST",
            "/api/workers/register",
            json={
                "id": worker_id,
                "hostname": hostname,
                "platform": platform,
                "tags": tags,
                "slots": slots,
            },
        )

    def heartbeat(self, worker_id: str, active_shards: int) -> dict:
        return self._request(
            "POST",
            "/api/workers/heartbeat",
            json={"worker_id": worker_id, "active_shards": active_shards},
        )

    def claim(self, worker_id: str, tags: list[str], slots: int) -> list[dict]:
        payload = self._request(
            "POST",
            "/api/workers/claim",
            retries=0,
            json={"worker_id": worker_id, "tags": tags, "slots": slots},
        )
        return payload.get("shards", [])

    def progress(
        self,
        shard_id: int,
        *,
        worker_id: str,
        done: int,
        total: int | None,
        checkpoint: dict | None,
    ) -> bool:
        payload = self._request(
            "POST",
            f"/api/workers/shards/{shard_id}/progress",
            json={
                "worker_id": worker_id,
                "done": done,
                "total": total,
                "checkpoint": checkpoint,
            },
        )
        return bool(payload and payload.get("cancel"))

    def shard_heartbeat(self, shard_id: int, worker_id: str) -> bool:
        payload = self._request(
            "POST",
            f"/api/workers/shards/{shard_id}/heartbeat",
            json={"worker_id": worker_id},
        )
        return bool(payload and payload.get("cancel"))

    def finish(self, shard_id: int, payload: dict) -> dict:
        return self._request("POST", f"/api/workers/shards/{shard_id}/finish", json=payload)

    # ------------------------------------------------------------------ 文件

    def download(self, path: str, dest: Path, *, expected_sha256: str | None = None) -> Path:
        dest.parent.mkdir(parents=True, exist_ok=True)
        # 唯一临时文件 + 原子替换：并发下载同一 checksum 时互不踩踏
        tmp = dest.with_suffix(dest.suffix + f".part-{os.getpid()}-{uuid.uuid4().hex[:8]}")
        try:
            digest = hashlib.sha256()
            with self.session.get(self._url(path), stream=True, timeout=self.timeout) as response:
                if response.status_code >= 400:
                    raise ApiError(f"下载任务包失败：{response.status_code}")
                with tmp.open("wb") as handle:
                    for chunk in response.iter_content(262144):
                        if not chunk:
                            continue
                        handle.write(chunk)
                        digest.update(chunk)
            if expected_sha256 and digest.hexdigest() != expected_sha256:
                raise ApiError("任务包校验失败（sha256 不匹配）")
            tmp.replace(dest)
            return dest
        finally:
            tmp.unlink(missing_ok=True)
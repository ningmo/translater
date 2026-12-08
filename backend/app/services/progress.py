"""批次进度的内存事件流 + SSE 推送。

事件在 ``record_progress`` / ``finish_shard`` 时发布；SSE 订阅端按批次过滤。
单进程内存实现足够当前形态；多实例部署时把 ``publish`` 换成 Redis Pub/Sub 即可。
"""

from __future__ import annotations

import asyncio
import json
import threading
import time
from collections import defaultdict, deque
from typing import Any, AsyncIterator

MAX_EVENTS_PER_BATCH = 200


class ProgressHub:
    def __init__(self) -> None:
        self._events: dict[int, deque[dict[str, Any]]] = defaultdict(lambda: deque(maxlen=MAX_EVENTS_PER_BATCH))
        self._waiters: dict[int, set[asyncio.Queue]] = defaultdict(set)
        self._loop: asyncio.AbstractEventLoop | None = None
        self._lock = threading.Lock()

    # ------------------------------------------------------------------ 发布

    def publish(self, batch_id: int, event: dict[str, Any]) -> None:
        event = {"ts": time.time(), **event}
        with self._lock:
            self._events[batch_id].append(event)
            waiters = list(self._waiters.get(batch_id, ()))
        loop = self._loop
        if loop is not None:
            for queue in waiters:
                loop.call_soon_threadsafe(queue.put_nowait, event)

    def attach_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop

    # ------------------------------------------------------------------ 订阅

    def history(self, batch_id: int, *, after_ts: float = 0.0) -> list[dict[str, Any]]:
        with self._lock:
            events = list(self._events.get(batch_id, ()))
        return [event for event in events if event["ts"] > after_ts]

    async def subscribe(self, batch_id: int) -> AsyncIterator[dict[str, Any]]:
        queue: asyncio.Queue = asyncio.Queue()
        last_ts = time.time() - 600  # 最近 10 分钟的事件先补发
        for event in self.history(batch_id, after_ts=last_ts):
            last_ts = max(last_ts, event["ts"])
            yield event

        with self._lock:
            self._waiters[batch_id].add(queue)
        try:
            while True:
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=15.0)
                except asyncio.TimeoutError:
                    yield {"type": "ping", "ts": time.time()}
                    continue
                if event["ts"] <= last_ts:
                    continue
                last_ts = event["ts"]
                yield event
        finally:
            with self._lock:
                self._waiters[batch_id].discard(queue)
                if not self._waiters[batch_id]:
                    self._waiters.pop(batch_id, None)


hub = ProgressHub()


def publish_progress(batch_id: int, shard_id: int, done: int, total: int | None, checkpoint: dict | None) -> None:
    hub.publish(
        batch_id,
        {
            "type": "progress",
            "batch_id": batch_id,
            "shard_id": shard_id,
            "data": {"done": done, "total": total, "checkpoint": checkpoint or {}},
        },
    )


def publish_shard_status(batch_id: int, shard_id: int, status: str, *, records: int = 0, message: str | None = None) -> None:
    hub.publish(
        batch_id,
        {
            "type": "shard",
            "batch_id": batch_id,
            "shard_id": shard_id,
            "data": {"status": status, "records": records, "message": message},
        },
    )


def publish_batch_status(batch_id: int, status: str, *, record_count: int = 0) -> None:
    hub.publish(batch_id, {"type": "batch", "batch_id": batch_id, "data": {"status": status, "record_count": record_count}})


def sse_format(event: dict[str, Any]) -> str:
    return f"data: {json.dumps(event, ensure_ascii=False, default=str)}\n\n"
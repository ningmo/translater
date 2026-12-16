"""批次进度的内存事件流 + SSE 推送。

事件在 ``record_progress`` / ``finish_shard`` 时发布；SSE 订阅端按批次过滤。
单进程内存实现足够当前形态；多实例部署时把 ``publish`` 换成 Redis Pub/Sub 即可。
"""

from __future__ import annotations

import asyncio
import itertools
import json
import threading
import time
from collections import defaultdict, deque
from typing import Any, AsyncIterator

MAX_EVENTS_PER_BATCH = 200
MAX_TRACKED_BATCHES = 500
SUBSCRIBER_QUEUE_MAX = 256


class ProgressHub:
    def __init__(self) -> None:
        self._events: dict[int, deque[dict[str, Any]]] = defaultdict(
            lambda: deque(maxlen=MAX_EVENTS_PER_BATCH)
        )
        self._waiters: dict[int, set[asyncio.Queue]] = defaultdict(set)
        self._loop: asyncio.AbstractEventLoop | None = None
        self._lock = threading.Lock()
        self._seq = itertools.count(1)
        self._event_order: deque[int] = deque(maxlen=MAX_TRACKED_BATCHES)

    # ------------------------------------------------------------------ 发布

    @staticmethod
    def _put_nowait_drop_oldest(queue: "asyncio.Queue[dict[str, Any]]", event: dict[str, Any]) -> None:
        """满队丢最旧再入队，保证最新事件可达且不抛 QueueFull。"""
        try:
            queue.put_nowait(event)
        except asyncio.QueueFull:
            try:
                queue.get_nowait()
            except asyncio.QueueEmpty:
                pass
            try:
                queue.put_nowait(event)
            except asyncio.QueueFull:  # pragma: no cover - 理论不可达
                pass

    def publish(self, batch_id: int, event: dict[str, Any]) -> None:
        # 单调序号：订阅端用它去重历史回放与新推送重叠的部分
        event = {"ts": time.time(), "seq": next(self._seq), **event}
        with self._lock:
            if batch_id not in self._events:
                # 容量淘汰：只保留最近活跃的批次事件；仍有活跃订阅者的
                # 批次不淘汰，避免其历史事件被清空
                if len(self._event_order) >= MAX_TRACKED_BATCHES:
                    for candidate in list(self._event_order):
                        if candidate == batch_id:
                            continue
                        if self._waiters.get(candidate):
                            continue
                        self._event_order.remove(candidate)
                        self._events.pop(candidate, None)
                        self._waiters.pop(candidate, None)
                        break
                self._event_order.append(batch_id)
            self._events[batch_id].append(event)
            waiters = list(self._waiters.get(batch_id, ()))
        loop = self._loop
        if loop is not None:
            for queue in waiters:
                try:
                    loop.call_soon_threadsafe(self._put_nowait_drop_oldest, queue, event)
                except RuntimeError:
                    # 事件循环已关闭（进程退出中），丢弃推送即可
                    pass

    def attach_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop

    # ------------------------------------------------------------------ 订阅

    def history(self, batch_id: int, *, after_ts: float = 0.0) -> list[dict[str, Any]]:
        with self._lock:
            events = list(self._events.get(batch_id, ()))
        return [event for event in events if event["ts"] > after_ts]

    async def subscribe(self, batch_id: int) -> AsyncIterator[dict[str, Any]]:
        queue: asyncio.Queue = asyncio.Queue(maxsize=SUBSCRIBER_QUEUE_MAX)
        last_ts = time.time() - 600  # 最近 10 分钟的事件先补发
        last_seq = 0
        # 先注册等待者再补历史，避免补历史与新事件之间的窗口漏推；
        # 新推送会在队列里等着，按 seq 去重。
        with self._lock:
            self._waiters[batch_id].add(queue)
        try:
            for event in self.history(batch_id, after_ts=last_ts):
                last_ts = max(last_ts, event["ts"])
                last_seq = max(last_seq, event.get("seq") or 0)
                yield event

            while True:
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=15.0)
                except asyncio.TimeoutError:
                    yield {"type": "ping", "ts": time.time()}
                    continue
                seq = event.get("seq") or 0
                if event["ts"] <= last_ts and seq <= last_seq:
                    continue
                last_ts = max(last_ts, event["ts"])
                last_seq = max(last_seq, seq)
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

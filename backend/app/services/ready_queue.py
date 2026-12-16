"""Redis 就绪队列：分片进入 pending 时入队，Worker claim 时优先消费。

Redis 不可用时自动回退数据库轮询，队列不是权威数据源。
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Any

from ..config import settings

logger = logging.getLogger(__name__)
QUEUE_KEY = "collector:shards:pending"

# Redis 连续失败后的冷却时长（秒），期间直接走数据库轮询
FAILURE_COOLDOWN_S = 30.0

_client: Any = None
_failed = False
_failed_at = 0.0
_lock = threading.Lock()


def get_redis() -> Any:
    global _client, _failed, _failed_at
    if not settings.redis_url:
        return None
    with _lock:
        if _failed and (time.monotonic() - _failed_at) < FAILURE_COOLDOWN_S:
            return None
        if _client is None:
            try:
                import redis

                client = redis.Redis.from_url(
                    settings.redis_url,
                    decode_responses=True,
                    socket_timeout=2,
                    socket_connect_timeout=2,
                )
                client.ping()
                _client = client
                _failed = False
                logger.info("Redis 就绪队列已连接：%s", settings.redis_url)
            except Exception as exc:  # noqa: BLE001 - 队列不可用时回退
                _failed = True
                _failed_at = time.monotonic()
                logger.warning("Redis 不可用，回退数据库轮询：%s", exc)
                return None
    return _client


def _mark_failed() -> None:
    global _client, _failed, _failed_at
    with _lock:
        _client = None
        _failed = True
        _failed_at = time.monotonic()


def enqueue_shards(shard_ids: list[int]) -> None:
    client = get_redis()
    if client is None or not shard_ids:
        return
    try:
        client.rpush(QUEUE_KEY, *[str(shard_id) for shard_id in shard_ids])
    except Exception as exc:  # noqa: BLE001
        logger.warning("分片入队失败：%s", exc)
        _mark_failed()


def pop_shards(limit: int) -> list[int]:
    client = get_redis()
    if client is None or limit <= 0:
        return []
    try:
        items = client.lpop(QUEUE_KEY, limit)
    except Exception as exc:  # noqa: BLE001
        logger.warning("从 Redis 取分片失败：%s", exc)
        _mark_failed()
        return []
    # redis-py 在 count=1 时返回字符串，count>1 才返回列表；统一处理
    if items is None:
        return []
    if isinstance(items, (str, int, bytes)):
        items = [items]
    result = []
    for item in items:
        try:
            result.append(int(item))
        except (TypeError, ValueError):
            continue
    return result


def reset_client() -> None:
    """测试用：重置连接状态。"""
    global _client, _failed, _failed_at
    with _lock:
        _client = None
        _failed = False
        _failed_at = 0.0

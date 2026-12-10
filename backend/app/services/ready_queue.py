"""Redis 就绪队列：分片进入 pending 时入队，Worker claim 时优先消费。

Redis 不可用时自动回退数据库轮询，队列不是权威数据源。
"""

from __future__ import annotations

import logging
from typing import Any

from ..config import settings

logger = logging.getLogger(__name__)
QUEUE_KEY = "collector:shards:pending"

_client: Any = None
_failed = False


def get_redis() -> Any:
    global _client, _failed
    if not settings.redis_url or _failed:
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
            logger.info("Redis 就绪队列已连接：%s", settings.redis_url)
        except Exception as exc:  # noqa: BLE001 - 队列不可用时回退
            _failed = True
            logger.warning("Redis 不可用，回退数据库轮询：%s", exc)
            return None
    return _client


def enqueue_shards(shard_ids: list[int]) -> None:
    client = get_redis()
    if client is None or not shard_ids:
        return
    try:
        client.rpush(QUEUE_KEY, *[str(shard_id) for shard_id in shard_ids])
    except Exception as exc:  # noqa: BLE001
        logger.warning("分片入队失败：%s", exc)


def pop_shards(limit: int) -> list[int]:
    client = get_redis()
    if client is None or limit <= 0:
        return []
    try:
        items = client.lpop(QUEUE_KEY, limit)
    except Exception as exc:  # noqa: BLE001
        logger.warning("从 Redis 取分片失败：%s", exc)
        return []
    result = []
    for item in items or []:
        try:
            result.append(int(item))
        except (TypeError, ValueError):
            continue
    return result


def reset_client() -> None:
    """测试用：重置连接状态。"""
    global _client, _failed
    _client = None
    _failed = False

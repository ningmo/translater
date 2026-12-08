"""任务运行时上下文：日志、断点、进度、取消与 HTTP 客户端。"""

from __future__ import annotations

import logging
import threading
import time
from typing import Any, Callable

from .errors import JobCancelled, RetryableError

DEFAULT_USER_AGENT = "collector-platform/0.1 (+https://collector.local)"

try:  # requests 是 SDK 的依赖，缺失时也不影响不使用 HTTP 的任务
    import requests
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry
except ImportError:  # pragma: no cover
    requests = None
    HTTPAdapter = None
    Retry = None


class Context:
    """传给 ``Crawler.run`` / ``Transform.process`` 的运行时对象。

    平台保证：
    - ``save_checkpoint`` 写下的数据在分片重试/续跑时原样传回；
    - ``progress`` 上报的进度用于批次进度条；
    - ``raise_if_cancelled`` / ``sleep`` 会在平台暂停或取消时抛出 ``JobCancelled``。
    """

    def __init__(
        self,
        params: dict[str, Any] | None = None,
        *,
        logger: logging.Logger | None = None,
        checkpoint: dict[str, Any] | None = None,
        checkpoint_saver: Callable[[dict[str, Any]], None] | None = None,
        progress_cb: Callable[[dict[str, Any]], None] | None = None,
        cancel_event: threading.Event | None = None,
        max_results_per_query: int | None = None,
        task_name: str | None = None,
    ):
        self.params = dict(params or {})
        self.task_name = task_name
        self.logger = logger or logging.getLogger("collector")
        self.checkpoint: dict[str, Any] = dict(checkpoint or {})
        self.estimated_total: int | None = None
        self.records_yielded = 0
        self.max_results_per_query = max_results_per_query
        self._checkpoint_saver = checkpoint_saver
        self._progress_cb = progress_cb
        self._cancel_event = cancel_event or threading.Event()
        self._last_progress_at = 0.0

    # ------------------------------------------------------------------ 取消

    @property
    def cancelled(self) -> bool:
        return self._cancel_event.is_set()

    def cancel(self) -> None:
        self._cancel_event.set()

    def raise_if_cancelled(self) -> None:
        if self.cancelled:
            raise JobCancelled("任务已被平台停止")

    def sleep(self, seconds: float) -> None:
        """可被取消打断的 sleep，用于限速。"""
        deadline = time.monotonic() + max(0.0, seconds)
        while True:
            self.raise_if_cancelled()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            time.sleep(min(0.5, remaining))

    # ------------------------------------------------------------------ 日志

    def log(self, message: str, *args: Any, level: str = "info") -> None:
        self.logger.log(getattr(logging, level.upper(), logging.INFO), message, *args)

    def debug(self, message: str, *args: Any) -> None:
        self.log(message, *args, level="debug")

    def info(self, message: str, *args: Any) -> None:
        self.log(message, *args, level="info")

    def warning(self, message: str, *args: Any) -> None:
        self.log(message, *args, level="warning")

    def error(self, message: str, *args: Any) -> None:
        self.log(message, *args, level="error")

    # ------------------------------------------------------------------ 断点

    def save_checkpoint(self, data: dict[str, Any]) -> None:
        """保存断点。调用前应确保此前产出的数据已经被平台持久化。"""
        self.checkpoint = dict(data)
        if self._checkpoint_saver is not None:
            self._checkpoint_saver(dict(data))

    # ------------------------------------------------------------------ 进度

    def progress(self, done: int | None = None, total: int | None = None, *, force: bool = False) -> None:
        """上报进度；默认 1 秒节流，``force=True`` 立即上报。"""
        if done is not None:
            self.records_yielded = done
        if total is not None:
            self.estimated_total = total
        now = time.monotonic()
        if not force and now - self._last_progress_at < 1.0:
            return
        self._last_progress_at = now
        if self._progress_cb is not None:
            self._progress_cb(
                {
                    "done": self.records_yielded,
                    "total": self.estimated_total,
                    "checkpoint": dict(self.checkpoint),
                }
            )

    # ------------------------------------------------------------------ HTTP

    def http_session(
        self,
        *,
        headers: dict[str, str] | None = None,
        retries: int = 3,
        backoff: float = 1.5,
        timeout: float = 20.0,
    ):
        """返回带默认 UA、超时与自动重试的 requests.Session。

        429/5xx/连接错误会按 backoff 自动重试；任务代码可继续用
        ``session.get(...)`` 等常规写法。
        """
        if requests is None:  # pragma: no cover
            raise RuntimeError("未安装 requests，无法使用 http_session")

        session = requests.Session()
        retry = Retry(
            total=retries,
            backoff_factor=backoff,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=frozenset({"GET", "POST", "HEAD"}),
            respect_retry_after_header=True,
        )
        adapter = HTTPAdapter(max_retries=retry, pool_connections=8, pool_maxsize=8)
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        session.headers.update({"User-Agent": DEFAULT_USER_AGENT, "Accept": "application/json, */*"})
        if headers:
            session.headers.update(headers)
        session.request = _wrap_request(session.request, timeout)  # type: ignore[method-assign]
        return session


def _wrap_request(request_fn, timeout: float):
    """补默认超时，并把 requests 的重试耗尽/网络错误转换为 RetryableError。"""

    def wrapper(method, url, **kwargs):
        kwargs.setdefault("timeout", timeout)
        try:
            return request_fn(method, url, **kwargs)
        except requests.exceptions.RetryError as exc:
            raise RetryableError(f"请求重试耗尽：{exc}") from exc
        except requests.exceptions.Timeout as exc:
            raise RetryableError(f"请求超时：{exc}") from exc
        except requests.exceptions.ConnectionError as exc:
            raise RetryableError(f"连接失败：{exc}") from exc

    return wrapper
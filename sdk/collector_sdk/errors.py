"""任务包可抛出的异常类型。

平台据此决定重试策略：

- ``RetryableError``：网络抖动、429、5xx、代理失效等，按退避策略重试。
- ``FatalError``：参数错误、目标结构变化、代码缺陷，立即失败不重试。
- ``TruncatedError``：单查询触达平台结果上限（默认 10000），
  平台会据此对当前分片做动态再拆分。
- ``JobCancelled``：平台通知停止（暂停/取消），保存断点后退出。
"""

from __future__ import annotations


class CollectorError(Exception):
    """所有任务异常的基类。"""


class RetryableError(CollectorError):
    """可安全重试的错误。``retry_after`` 为建议的等待秒数（如 429 的 Retry-After）。"""

    def __init__(self, message: str = "", *, retry_after: float | None = None):
        super().__init__(message)
        self.retry_after = retry_after


class FatalError(CollectorError):
    """不可重试的错误。"""


class TruncatedError(CollectorError):
    """结果被目标平台截断，需要进一步拆分条件。"""

    def __init__(self, message: str = "", *, limit: int | None = None):
        super().__init__(message)
        self.limit = limit


class JobCancelled(CollectorError):
    """任务被平台取消或暂停。"""

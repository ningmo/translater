"""collector_sdk —— 采集平台任务代码契约。

任务包实现 `Crawler` 或 `Transform`，平台负责调度、拆分、重试、断点与存储。
本地调试使用 `collector` 命令行，与平台运行时行为一致。
"""

from .base import Crawler, Transform
from .context import Context
from .errors import (
    CollectorError,
    FatalError,
    JobCancelled,
    RetryableError,
    TruncatedError,
)
from .manifest import (
    Limits,
    Manifest,
    ManifestError,
    OutputSpec,
    ParamSpec,
    SplitSpec,
    load_manifest,
    parse_manifest,
)

__version__ = "0.1.0"

__all__ = [
    "Crawler",
    "Transform",
    "Context",
    "CollectorError",
    "FatalError",
    "JobCancelled",
    "RetryableError",
    "TruncatedError",
    "Manifest",
    "ManifestError",
    "ParamSpec",
    "SplitSpec",
    "Limits",
    "OutputSpec",
    "load_manifest",
    "parse_manifest",
    "__version__",
]

"""任务代码必须实现的两个基类。"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, Iterable, Iterator

from .context import Context


class Crawler(ABC):
    """采集任务。

    平台把拆分后的一个分片交给 ``run``，任务只需产出记录；
    翻页、去重、重试、入库由平台负责。需要断点时调用
    ``ctx.save_checkpoint``，并在下次启动时从 ``checkpoint`` 恢复。
    """

    def count(self, ctx: Context, params: dict[str, Any]) -> int | None:
        """可选：返回当前条件下的结果总数，供拆分器判断是否需要继续切分。

        不支持或无法估算时返回 ``None``，平台会退化为静态/运行时拆分。
        """
        return None

    def list_options(self, ctx: Context, param_name: str) -> list[Any]:
        """可选：为 ``options_provider`` 声明的参数动态提供选项。"""
        return []

    @abstractmethod
    def run(
        self,
        ctx: Context,
        params: dict[str, Any],
        checkpoint: dict[str, Any] | None,
    ) -> Iterator[dict[str, Any]]:
        """产出记录。必须是生成器或在内部 yield。"""
        raise NotImplementedError


class Transform(ABC):
    """转换任务：消费上游记录，产出转换后的记录。"""

    @abstractmethod
    def process(
        self,
        ctx: Context,
        records: Iterable[dict[str, Any]],
        checkpoint: dict[str, Any] | None = None,
    ) -> Iterator[dict[str, Any]]:
        raise NotImplementedError
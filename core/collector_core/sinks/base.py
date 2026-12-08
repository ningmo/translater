"""Sink 接口：负责建表、加列与批量写入。"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any

from ..schema import TableSchema


class SinkError(RuntimeError):
    pass


class Sink(ABC):
    table_name: str = ""
    schema: TableSchema | None = None

    @abstractmethod
    def ensure_schema(self, schema: TableSchema) -> None: ...

    @abstractmethod
    def write(self, records: list[dict[str, Any]], schema: TableSchema) -> int: ...

    def close(self) -> None:  # pragma: no cover - 默认实现
        pass

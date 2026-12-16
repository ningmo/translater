"""JSONL 文件写入，便于无数据库环境下验证。"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from ..schema import TableSchema
from .base import Sink, SinkError


class FileSink(Sink):
    def __init__(self, directory: str, table_name: str, *, system_values: dict[str, Any] | None = None):
        name = (table_name or "").strip()
        if not name or "/" in name or "\\" in name or ".." in name or name in (".", ".."):
            raise SinkError(f"表名不合法：{table_name!r}")
        self.directory = Path(directory).resolve()
        self.directory.mkdir(parents=True, exist_ok=True)
        self.table_name = name
        self.path = (self.directory / f"{name}.jsonl").resolve()
        self.schema_path = (self.directory / f"{name}.schema.json").resolve()
        # 路径必须留在目录内，防路径遍历
        try:
            self.path.relative_to(self.directory)
            self.schema_path.relative_to(self.directory)
        except ValueError as exc:
            raise SinkError("表名越出文件目录范围") from exc
        self.system_values = dict(system_values or {})
        self._handle = None

    def ensure_schema(self, schema: TableSchema) -> None:
        self.schema = schema
        self.schema_path.write_text(
            json.dumps(schema.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8"
        )

    def write(self, records: list[dict[str, Any]], schema: TableSchema) -> int:
        if self.schema is None:
            self.ensure_schema(schema)
        if self._handle is None:
            self._handle = self.path.open("a", encoding="utf-8")
        crawled_at = datetime.now(timezone.utc).replace(tzinfo=None).isoformat()
        for record in records:
            row = dict(record)
            for key, value in self.system_values.items():
                row.setdefault(key, value)
            row.setdefault("_crawled_at", crawled_at)
            self._handle.write(json.dumps(row, ensure_ascii=False, default=str) + "\n")
        self._handle.flush()
        return len(records)

    def close(self) -> None:
        if self._handle is not None:
            self._handle.close()
            self._handle = None
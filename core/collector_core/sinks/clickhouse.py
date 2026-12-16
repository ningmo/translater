"""ClickHouse Sink（HTTP 接口，无需额外 SQLAlchemy 驱动）。

- 自动建表：主键存在且 write_mode=upsert 时使用 ReplacingMergeTree（后台合并去重）。
- 新字段自动 ALTER TABLE ADD COLUMN。
"""

from __future__ import annotations

import json
import re
from datetime import date, datetime, timezone
from typing import Any

import requests

from ..schema import TableSchema, type_of
from .base import Sink, SinkError

_CH_TYPES = {
    "bigint": "Int64",
    "double": "Float64",
    "bool": "UInt8",
    "datetime": "DateTime",
    "json": "String",
    "text": "String",
}

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _quote_table(table_name: str) -> str:
    name = (table_name or "").strip()
    if not name:
        raise SinkError("表名不能为空")
    if "." in name:
        schema, _, tail = name.partition(".")
        if not schema or not tail or not _IDENTIFIER_RE.match(schema) or not _IDENTIFIER_RE.match(tail):
            raise SinkError("表名只能包含字母、数字与下划线（支持 schema.table），且不能以数字开头")
        return f"`{schema}`.`{tail}`"
    if not _IDENTIFIER_RE.match(name):
        raise SinkError("表名只能包含字母、数字与下划线，且不能以数字开头")
    return f"`{name}`"


def _quote_column(name: str) -> str:
    if not _IDENTIFIER_RE.match(name or ""):
        raise SinkError(f"列名不合法：{name!r}")
    return f"`{name}`"


def _ch_type(name: str) -> str:
    return _CH_TYPES.get(name, "String")


def _normalize(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (dict, list, tuple)):
        return json.dumps(value, ensure_ascii=False, default=str)
    return value


class ClickHouseSink(Sink):
    def __init__(
        self,
        url: str,
        table_name: str,
        *,
        write_mode: str = "append",
        primary_key: list[str] | None = None,
        system_values: dict[str, Any] | None = None,
    ):
        self.url = url.rstrip("/")
        self.table_name = _quote_table(table_name)  # 启动时校验并缓存引用形式
        self.write_mode = write_mode
        self.primary_key = list(primary_key or [])
        self.system_values = dict(system_values or {})
        self.columns: dict[str, str] = {}
        self.session = requests.Session()

    def _query(self, sql: str, *, data: bytes | None = None) -> str:
        response = self.session.post(self.url, params={"query": sql}, data=data, timeout=120)
        try:
            if response.status_code >= 400:
                raise SinkError(f"ClickHouse 执行失败：{response.text[:500]}")
            return response.text
        finally:
            response.close()

    def ensure_schema(self, schema: TableSchema) -> None:
        self.schema = schema
        self.columns = {column.name: _ch_type(column.type) for column in schema.columns}
        columns = ", ".join(f"{_quote_column(name)} {ctype}" for name, ctype in self.columns.items())
        pk = [name for name in self.primary_key if name in self.columns]
        order_by = ", ".join(_quote_column(name) for name in pk) if pk else "tuple()"
        engine = "ReplacingMergeTree" if pk and self.write_mode == "upsert" else "MergeTree"
        self._query(
            f"CREATE TABLE IF NOT EXISTS {self.table_name} ({columns}) "
            f"ENGINE = {engine} ORDER BY ({order_by})"
        )
        self._ensure_columns()

    def _ensure_columns(self) -> None:
        described = self._query(f"DESCRIBE TABLE {self.table_name}")
        existing = {line.split("\t")[0] for line in described.splitlines() if line.strip()}
        for name, ctype in list(self.columns.items()):
            if name not in existing:
                self._query(f"ALTER TABLE {self.table_name} ADD COLUMN {_quote_column(name)} {ctype}")
            existing.add(name)

    def _evolve(self, rows: list[dict[str, Any]]) -> None:
        added = False
        for row in rows:
            for key, value in row.items():
                if key in self.columns:
                    continue
                ctype = _ch_type(type_of(value) or "text")
                self.columns[key] = ctype
                self._query(f"ALTER TABLE {self.table_name} ADD COLUMN {_quote_column(key)} {ctype}")
                added = True
        if added and self.schema is not None:
            for name in self.columns:
                if self.schema.column(name) is None:
                    self.schema.add_column(name, "text")

    def write(self, records: list[dict[str, Any]], schema: TableSchema) -> int:
        if not self.columns:
            self.ensure_schema(schema)

        now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        prepared = []
        for record in records:
            row = {key: _normalize(value) for key, value in record.items() if isinstance(key, str)}
            for key, value in self.system_values.items():
                row.setdefault(key, value)
            row.setdefault("_crawled_at", now)
            prepared.append(row)

        self._evolve(prepared)
        body = "\n".join(json.dumps(row, ensure_ascii=False, default=str) for row in prepared)
        self._query(f"INSERT INTO {self.table_name} FORMAT JSONEachRow", data=body.encode("utf-8"))
        return len(prepared)

    def close(self) -> None:
        """释放底层连接。"""
        self.session.close()

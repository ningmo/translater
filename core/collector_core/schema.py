"""从记录样本推断表结构，并支持后续按需加列。"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any, Iterable

SCALAR_TYPES = {"bool", "bigint", "double", "text", "datetime", "json"}

SYSTEM_COLUMN_NAMES = ("_batch_id", "_shard_id", "_crawled_at")


@dataclass
class ColumnDef:
    name: str
    type: str = "text"
    nullable: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {"name": self.name, "type": self.type, "nullable": self.nullable}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ColumnDef":
        return cls(
            name=data["name"],
            type=data.get("type", "text"),
            nullable=bool(data.get("nullable", True)),
        )


@dataclass
class TableSchema:
    columns: list[ColumnDef] = field(default_factory=list)
    primary_key: list[str] = field(default_factory=list)

    def column_names(self) -> list[str]:
        return [c.name for c in self.columns]

    def column(self, name: str) -> ColumnDef | None:
        for column in self.columns:
            if column.name == name:
                return column
        return None

    def add_column(self, name: str, type_: str = "text", nullable: bool = True) -> ColumnDef:
        column = ColumnDef(name=name, type=type_, nullable=nullable)
        self.columns.append(column)
        return column

    def to_dict(self) -> dict[str, Any]:
        return {
            "columns": [c.to_dict() for c in self.columns],
            "primary_key": list(self.primary_key),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "TableSchema":
        return cls(
            columns=[ColumnDef.from_dict(c) for c in data.get("columns", [])],
            primary_key=list(data.get("primary_key", [])),
        )


def type_of(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "bigint"
    if isinstance(value, float):
        return "double"
    if isinstance(value, (datetime, date)):
        return "datetime"
    if isinstance(value, (dict, list, tuple)):
        return "json"
    return "text"


def merge_type(left: str | None, right: str | None) -> str | None:
    if left is None:
        return right
    if right is None or left == right:
        return left
    if {left, right} <= {"bigint", "double"}:
        return "double"
    return "text"


def infer_schema(
    records: Iterable[dict[str, Any]],
    *,
    primary_key: Iterable[str] = (),
    sample_size: int = 500,
    with_system_columns: bool = True,
) -> TableSchema:
    """按出现顺序收集字段并合并类型；全为 None 的字段退化为 text。"""
    order: list[str] = []
    types: dict[str, str | None] = {}

    count = 0
    for record in records:
        count += 1
        if count > sample_size:
            break
        for key, value in record.items():
            if not isinstance(key, str) or not key:
                continue
            if key not in types:
                order.append(key)
                types[key] = None
            types[key] = merge_type(types[key], type_of(value))

    schema = TableSchema()
    for key in order:
        schema.add_column(key, types[key] or "text")

    if with_system_columns:
        existing = set(schema.column_names())
        if "_batch_id" not in existing:
            schema.add_column("_batch_id", "bigint", nullable=False)
        if "_shard_id" not in existing:
            schema.add_column("_shard_id", "bigint", nullable=False)
        if "_crawled_at" not in existing:
            schema.add_column("_crawled_at", "datetime", nullable=False)

    pk = [name for name in primary_key if name]
    schema.primary_key = [name for name in pk if schema.column(name) is not None]

    # 主键列不可空
    for column in schema.columns:
        if column.name in schema.primary_key:
            column.nullable = False
    return schema
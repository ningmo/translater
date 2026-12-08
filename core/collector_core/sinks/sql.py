"""SQLAlchemy 写入：自动建表、自动加列、按主键 upsert。"""

from __future__ import annotations

import json
from datetime import date, datetime, timezone
from typing import Any

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    Column,
    DateTime,
    Float,
    MetaData,
    Table,
    Text,
    create_engine,
    inspect,
    insert,
    text,
)
from sqlalchemy.engine import Engine

from ..engine import create_engine_for
from ..schema import ColumnDef, TableSchema, type_of
from .base import Sink, SinkError

_TYPE_MAP = {
    "bigint": BigInteger,
    "double": Float,
    "bool": Boolean,
    "datetime": DateTime,
    "json": JSON,
    "text": Text,
}

MAX_ADD_COLUMNS_PER_WRITE = 20


def sa_type(name: str):
    return _TYPE_MAP.get(name, Text)()


def _json_default(value: Any) -> str:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return str(value)


class SQLSink(Sink):
    def __init__(
        self,
        url: str,
        table_name: str,
        *,
        write_mode: str = "append",
        primary_key: list[str] | None = None,
        system_values: dict[str, Any] | None = None,
    ):
        parts = table_name.split(".")
        if len(parts) > 2:
            raise SinkError(f"表名不合法：{table_name}")
        self.schema_name = parts[0] if len(parts) == 2 else None
        self.table_name = parts[-1]
        self.url = url
        self.write_mode = write_mode
        self.primary_key = list(primary_key or [])
        self.system_values = dict(system_values or {})
        self.engine: Engine = create_engine_for(url, future=True)
        self.metadata = MetaData(schema=self.schema_name)
        self.table: Table | None = None
        self.schema: TableSchema | None = None

    # ------------------------------------------------------------------ 表结构

    def _qualified_name(self) -> str:
        preparer = self.engine.dialect.identifier_preparer
        if self.schema_name:
            return f"{preparer.quote(self.schema_name)}.{preparer.quote(self.table_name)}"
        return preparer.quote(self.table_name)

    def _build_table(self, schema: TableSchema) -> Table:
        columns = [
            Column(
                column.name,
                sa_type(column.type),
                primary_key=column.name in schema.primary_key,
                nullable=column.nullable and column.name not in schema.primary_key,
            )
            for column in schema.columns
        ]
        return Table(self.table_name, self.metadata, *columns)

    def _refresh_table(self) -> None:
        self.metadata = MetaData(schema=self.schema_name)
        self.table = Table(self.table_name, self.metadata, autoload_with=self.engine)

    def ensure_schema(self, schema: TableSchema) -> None:
        self.schema = schema
        inspector = inspect(self.engine)
        if not inspector.has_table(self.table_name, schema=self.schema_name):
            self.table = self._build_table(schema)
            try:
                self.table.create(self.engine)
                return
            except Exception:
                # 多个分片并发首次写入时可能同时建表，后到者建表失败但表已存在
                if not inspect(self.engine).has_table(self.table_name, schema=self.schema_name):
                    raise
                self._refresh_table()
                return

        self._refresh_table()
        existing = set(self.table.columns.keys())
        missing = [column for column in schema.columns if column.name not in existing]
        if missing:
            self._add_columns(missing)
            self._refresh_table()

    def _add_columns(self, columns: list[Any]) -> None:
        preparer = self.engine.dialect.identifier_preparer
        for column in columns:
            try:
                with self.engine.begin() as connection:
                    type_sql = sa_type(column.type).compile(dialect=self.engine.dialect)
                    connection.execute(
                        text(
                            f"ALTER TABLE {self._qualified_name()} "
                            f"ADD COLUMN {preparer.quote(column.name)} {type_sql}"
                        )
                    )
            except Exception:
                # 并发分片可能同时加同一列；若列已存在则视为成功
                existing = {
                    item["name"]
                    for item in inspect(self.engine).get_columns(
                        self.table_name, schema=self.schema_name
                    )
                }
                if column.name not in existing:
                    raise

    def _evolve(self, rows: list[dict[str, Any]]) -> None:
        """写入时出现新字段则自动加列（只加不删）。"""
        if self.table is None:
            raise SinkError("写入前必须先调用 ensure_schema")

        known = set(self.table.columns.keys())
        new_columns: list[str] = []
        types: dict[str, str | None] = {}
        for row in rows:
            for key, value in row.items():
                if key in known or key in types:
                    if key in types:
                        incoming = type_of(value)
                        if incoming and types[key] not in (None, incoming):
                            types[key] = "text"
                    continue
                types[key] = type_of(value)
                new_columns.append(key)

        if not new_columns:
            return

        if len(new_columns) > MAX_ADD_COLUMNS_PER_WRITE:
            raise SinkError(f"单批新增字段过多（{len(new_columns)}），请检查数据是否稳定")

        columns = []
        for name in new_columns:
            type_name = types[name] or "text"
            columns.append(ColumnDef(name=name, type=type_name))
            if self.schema is not None:
                self.schema.add_column(name, type_name)
        self._add_columns(columns)
        self._refresh_table()

    # ------------------------------------------------------------------ 写入

    def _prepare_row(self, record: dict[str, Any], crawled_at: datetime) -> dict[str, Any]:
        row: dict[str, Any] = {}
        for key, value in record.items():
            if not isinstance(key, str) or not key:
                continue
            if isinstance(value, (dict, list, tuple)):
                value = json.dumps(value, ensure_ascii=False, default=_json_default)
            row[key] = value
        for key, value in self.system_values.items():
            row.setdefault(key, value)
        row.setdefault("_crawled_at", crawled_at)
        return row

    def _insert_statement(self):
        table = self.table
        if table is None:
            raise SinkError("写入前必须先调用 ensure_schema")
        pk = [name for name in self.primary_key if name in table.columns]
        if self.write_mode != "upsert" or not pk:
            return insert(table)

        dialect = self.engine.dialect.name
        if dialect == "postgresql":
            from sqlalchemy.dialects.postgresql import insert as dialect_insert
        elif dialect == "sqlite":
            from sqlalchemy.dialects.sqlite import insert as dialect_insert
        elif dialect == "mysql":
            from sqlalchemy.dialects.mysql import insert as dialect_insert
        else:
            return insert(table)

        stmt = dialect_insert(table)
        update_columns = [column.name for column in table.columns if column.name not in pk]
        if dialect == "mysql":
            if update_columns:
                stmt = stmt.on_duplicate_key_update(
                    **{name: getattr(stmt.inserted, name) for name in update_columns}
                )
            return stmt

        if update_columns:
            stmt = stmt.on_conflict_do_update(
                index_elements=pk,
                set_={name: getattr(stmt.excluded, name) for name in update_columns},
            )
        else:
            stmt = stmt.on_conflict_do_nothing(index_elements=pk)
        return stmt

    def write(self, records: list[dict[str, Any]], schema: TableSchema) -> int:
        if not records:
            return 0
        if self.table is None:
            self.ensure_schema(schema)
        assert self.table is not None

        crawled_at = datetime.now(timezone.utc).replace(tzinfo=None)
        prepared = [self._prepare_row(record, crawled_at) for record in records]
        self._evolve(prepared)

        assert self.table is not None
        columns = list(self.table.columns.keys())
        rows = [{name: row.get(name) for name in columns} for row in prepared]

        stmt = self._insert_statement()
        with self.engine.begin() as connection:
            connection.execute(stmt, rows)
        return len(rows)

    def close(self) -> None:
        self.engine.dispose()
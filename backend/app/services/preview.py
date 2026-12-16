"""读取目标库/文件中的采集结果，供数据预览使用。"""

from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path
from typing import Any

from collector_core.datasource import build_connection_url, validate_table_name
from collector_core.engine import create_engine_for
from collector_core.read import count_source_rows, iter_source_rows
from sqlalchemy import MetaData, Table, func, inspect, select

from ..models import DataSource
from ..security import decrypt_secret


def _jsonable(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return value


def _empty(table: str) -> dict[str, Any]:
    return {"table": table, "columns": [], "rows": [], "total": 0}


def _looks_missing(exc: Exception) -> bool:
    text = str(exc).lower()
    return any(
        marker in text
        for marker in ("unknown table", "doesn't exist", "does not exist", "no such table")
    )


def _conn_url(data_source: DataSource) -> str:
    return build_connection_url(
        data_source.kind,
        data_source.conn_json or {},
        decrypt_secret(data_source.secret_encrypted),
    )


def _preview_generic(kind: str, url: str, table: str, batch_id: int | None, limit: int) -> dict[str, Any]:
    rows: list[dict[str, Any]] = []
    columns: list[str] = []
    try:
        total = count_source_rows(kind, url=url, table=table, batch_id=batch_id)
        for row in iter_source_rows(kind, url=url, table=table, batch_id=batch_id, limit=limit):
            for key, value in row.items():
                if key not in columns:
                    columns.append(key)
            rows.append({key: _jsonable(value) for key, value in row.items()})
    except Exception as exc:  # noqa: BLE001 - 表不存在时视为空
        if _looks_missing(exc):
            return _empty(table)
        raise
    return {"table": table, "columns": columns, "rows": rows, "total": total}


def preview_table(
    data_source: DataSource,
    table: str,
    *,
    batch_id: int | None = None,
    limit: int = 100,
) -> dict[str, Any]:
    # 统一校验表名（支持 schema.table），防注入与路径遍历
    table = validate_table_name(table)
    if data_source.kind == "file":
        return _preview_file(data_source, table, batch_id=batch_id, limit=limit)
    if data_source.kind in ("clickhouse", "mongodb"):
        return _preview_generic(data_source.kind, _conn_url(data_source), table, batch_id, limit)

    url = build_connection_url(
        data_source.kind,
        data_source.conn_json or {},
        decrypt_secret(data_source.secret_encrypted),
    )
    engine = create_engine_for(url)
    try:
        inspector = inspect(engine)
        schema = None
        plain = table
        if "." in table:
            schema, _, plain = table.partition(".")
        if not inspector.has_table(plain, schema=schema):
            return _empty(table)

        metadata = MetaData()
        table_obj = Table(plain, metadata, autoload_with=engine, schema=schema)
        stmt = select(table_obj)
        count_stmt = select(func.count()).select_from(table_obj)
        if batch_id is not None and "_batch_id" in table_obj.columns:
            stmt = stmt.where(table_obj.c._batch_id == batch_id)
            count_stmt = count_stmt.where(table_obj.c._batch_id == batch_id)
        stmt = stmt.limit(limit)

        with engine.connect() as connection:
            result = connection.execute(stmt)
            columns = list(result.keys())
            rows = [
                {key: _jsonable(value) for key, value in row._mapping.items()}
                for row in result
            ]
            total = connection.scalar(count_stmt) or 0

        return {"table": table, "columns": columns, "rows": rows, "total": total}
    finally:
        engine.dispose()


def _preview_file(
    data_source: DataSource,
    table: str,
    *,
    batch_id: int | None,
    limit: int,
) -> dict[str, Any]:
    name = (table or "").strip()
    if "/" in name or "\\" in name or ".." in name or name in (".", ".."):
        return _empty(table)
    directory = Path((data_source.conn_json or {}).get("path") or "").resolve()
    path = (directory / f"{name}.jsonl").resolve()
    try:
        path.relative_to(directory)
    except ValueError:
        return _empty(table)
    if not path.exists():
        return _empty(table)

    rows: list[dict[str, Any]] = []
    columns: list[str] = []
    total = 0
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            if batch_id is not None and row.get("_batch_id") != batch_id:
                continue
            total += 1
            if len(rows) < limit:
                for key in row:
                    if key not in columns:
                        columns.append(key)
                rows.append(row)
    return {"table": table, "columns": columns, "rows": rows, "total": total}
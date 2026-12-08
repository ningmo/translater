"""从目标存储读取已采集的数据（预览、导出、工作流输入共用）。

支持 SQL 数据库、JSONL 文件、ClickHouse（HTTP）、MongoDB。
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Iterator

from sqlalchemy import MetaData, Table, select

from .engine import create_engine_for


# --------------------------------------------------------------------------- SQL


def iter_sql_rows(
    url: str,
    table: str,
    *,
    batch_id: int | None = None,
    limit: int | None = None,
) -> Iterator[dict[str, Any]]:
    engine = create_engine_for(url)
    try:
        metadata = MetaData()
        table_obj = Table(table, metadata, autoload_with=engine)
        query = select(table_obj)
        if batch_id is not None and "_batch_id" in table_obj.columns:
            query = query.where(table_obj.c._batch_id == batch_id)
        if limit is not None:
            query = query.limit(limit)
        with engine.connect() as connection:
            result = connection.execution_options(stream_results=True).execute(query)
            for row in result:
                yield dict(row._mapping)
    finally:
        engine.dispose()


def count_sql_rows(url: str, table: str, *, batch_id: int | None = None) -> int:
    from sqlalchemy import func, inspect

    engine = create_engine_for(url)
    try:
        if not inspect(engine).has_table(table):
            return 0
        metadata = MetaData()
        table_obj = Table(table, metadata, autoload_with=engine)
        query = select(func.count()).select_from(table_obj)
        if batch_id is not None and "_batch_id" in table_obj.columns:
            query = query.where(table_obj.c._batch_id == batch_id)
        with engine.connect() as connection:
            return int(connection.scalar(query) or 0)
    finally:
        engine.dispose()


# --------------------------------------------------------------------------- 文件


def iter_file_rows(
    directory: str,
    table: str,
    *,
    batch_id: int | None = None,
    limit: int | None = None,
) -> Iterator[dict[str, Any]]:
    path = Path(directory) / f"{table}.jsonl"
    if not path.exists():
        return
    count = 0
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
            yield row
            count += 1
            if limit is not None and count >= limit:
                return


def count_file_rows(directory: str, table: str, *, batch_id: int | None = None) -> int:
    total = 0
    for _ in iter_file_rows(directory, table, batch_id=batch_id):
        total += 1
    return total


# --------------------------------------------------------------------------- ClickHouse


def _ch_query(url: str, sql: str, *, stream: bool = False):
    import requests

    response = requests.post(url, params={"query": sql}, timeout=180, stream=stream)
    if response.status_code >= 400:
        raise RuntimeError(f"ClickHouse 查询失败：{response.text[:300]}")
    return response


def _ch_columns(url: str, table: str) -> set[str]:
    try:
        text = _ch_query(url, f"DESCRIBE TABLE `{table}`").text
    except Exception:  # noqa: BLE001 - 表不存在时由调用方处理
        return set()
    return {line.split("\t")[0] for line in text.splitlines() if line.strip()}


def iter_clickhouse_rows(
    url: str,
    table: str,
    *,
    batch_id: int | None = None,
    limit: int | None = None,
) -> Iterator[dict[str, Any]]:
    where = ""
    if batch_id is not None and "_batch_id" in _ch_columns(url, table):
        where = f" WHERE `_batch_id` = {int(batch_id)}"
    body = f"SELECT * FROM `{table}`{where} FORMAT JSONEachRow"
    response = _ch_query(url, body, stream=True)
    count = 0
    for line in response.iter_lines(decode_unicode=True):
        line = (line or "").strip()
        if not line:
            continue
        yield json.loads(line)
        count += 1
        if limit is not None and count >= limit:
            return


def count_clickhouse_rows(url: str, table: str, *, batch_id: int | None = None) -> int:
    where = ""
    if batch_id is not None and "_batch_id" in _ch_columns(url, table):
        where = f" WHERE `_batch_id` = {int(batch_id)}"
    text = _ch_query(url, f"SELECT count() FROM `{table}`{where} FORMAT TSV").text.strip()
    return int(text or 0)


# --------------------------------------------------------------------------- MongoDB


def iter_mongo_rows(
    url: str,
    collection: str,
    *,
    batch_id: int | None = None,
    limit: int | None = None,
) -> Iterator[dict[str, Any]]:
    from pymongo import MongoClient

    client = MongoClient(url, serverSelectionTimeoutMS=5000)
    try:
        database = client.get_default_database()
        query: dict[str, Any] = {}
        if batch_id is not None:
            query["_batch_id"] = batch_id
        cursor = database[collection].find(query)
        if limit is not None:
            cursor = cursor.limit(limit)
        for document in cursor:
            document.pop("_id", None)
            yield dict(document)
    finally:
        client.close()


def count_mongo_rows(url: str, collection: str, *, batch_id: int | None = None) -> int:
    from pymongo import MongoClient

    client = MongoClient(url, serverSelectionTimeoutMS=5000)
    try:
        database = client.get_default_database()
        query: dict[str, Any] = {}
        if batch_id is not None:
            query["_batch_id"] = batch_id
        return int(database[collection].count_documents(query))
    finally:
        client.close()


# --------------------------------------------------------------------------- 统一入口


def iter_source_rows(
    kind: str,
    *,
    url: str = "",
    directory: str | None = None,
    table: str = "",
    batch_id: int | None = None,
    limit: int | None = None,
) -> Iterator[dict[str, Any]]:
    if kind == "file":
        yield from iter_file_rows(directory or "", table, batch_id=batch_id, limit=limit)
    elif kind == "clickhouse":
        yield from iter_clickhouse_rows(url, table, batch_id=batch_id, limit=limit)
    elif kind == "mongodb":
        yield from iter_mongo_rows(url, table, batch_id=batch_id, limit=limit)
    else:
        yield from iter_sql_rows(url, table, batch_id=batch_id, limit=limit)


def count_source_rows(
    kind: str,
    *,
    url: str = "",
    directory: str | None = None,
    table: str = "",
    batch_id: int | None = None,
) -> int:
    if kind == "file":
        return count_file_rows(directory or "", table, batch_id=batch_id)
    if kind == "clickhouse":
        return count_clickhouse_rows(url, table, batch_id=batch_id)
    if kind == "mongodb":
        return count_mongo_rows(url, table, batch_id=batch_id)
    return count_sql_rows(url, table, batch_id=batch_id)
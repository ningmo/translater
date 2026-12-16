"""从目标存储读取已采集的数据（预览、导出、工作流输入共用）。

支持 SQL 数据库、JSONL 文件、ClickHouse（HTTP）、MongoDB。
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Iterator

from sqlalchemy import MetaData, Table, select

from .engine import create_engine_for


# --------------------------------------------------------------------------- 标识符


_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _split_table_name(table: str) -> tuple[str, str]:
    """返回 (quoted identifier, plain suffix)；支持 schema.table。"""
    name = (table or "").strip()
    if not name:
        raise ValueError("表名不能为空")
    if "." in name:
        schema, _, tail = name.partition(".")
        if not schema or not tail or not _IDENTIFIER_RE.match(schema) or not _IDENTIFIER_RE.match(tail):
            raise ValueError("表名只能包含字母、数字与下划线（支持 schema.table），且不能以数字开头")
        return f"`{schema}`.`{tail}`", tail
    if not _IDENTIFIER_RE.match(name):
        raise ValueError("表名只能包含字母、数字与下划线，且不能以数字开头")
    return f"`{name}`", name


def quote_identifier(table: str) -> str:
    """校验并引用表名（ClickHouse SQL 用），防注入。"""
    quoted, _ = _split_table_name(table)
    return quoted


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
        schema = None
        plain = table
        if "." in table:
            schema, _, plain = table.partition(".")
        table_obj = Table(plain, metadata, autoload_with=engine, schema=schema)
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
        inspector = inspect(engine)
        # 支持 schema.table：检查对应 schema 下是否存在
        schema = None
        plain = table
        if "." in table:
            schema, _, plain = table.partition(".")
            if not inspector.has_table(plain, schema=schema):
                return 0
        elif not inspector.has_table(table):
            return 0
        metadata = MetaData()
        table_obj = Table(plain, metadata, autoload_with=engine, schema=schema)
        query = select(func.count()).select_from(table_obj)
        if batch_id is not None and "_batch_id" in table_obj.columns:
            query = query.where(table_obj.c._batch_id == batch_id)
        with engine.connect() as connection:
            return int(connection.scalar(query) or 0)
    finally:
        engine.dispose()


# --------------------------------------------------------------------------- 文件


def _file_path(directory: str, table: str) -> Path:
    """表名安全校验 + 路径限制在目录内，防路径遍历。"""
    name = (table or "").strip()
    if not name:
        raise ValueError("表名不能为空")
    if "/" in name or "\\" in name or name in (".", "..") or ".." in name:
        raise ValueError("表名不能包含路径分隔符")
    if "." in name:
        raise ValueError("文件目录不支持 schema.table 形式")
    root = Path(directory).resolve()
    path = (root / f"{name}.jsonl").resolve()
    try:
        path.relative_to(root)
    except ValueError as exc:
        raise ValueError("表名越出文件目录范围") from exc
    return path


def iter_file_rows(
    directory: str,
    table: str,
    *,
    batch_id: int | None = None,
    limit: int | None = None,
) -> Iterator[dict[str, Any]]:
    path = _file_path(directory, table)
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
        try:
            detail = response.text[:300]
        finally:
            response.close()
        raise RuntimeError(f"ClickHouse 查询失败：{detail}")
    return response


def _ch_columns(url: str, table: str) -> set[str]:
    try:
        response = _ch_query(url, f"DESCRIBE TABLE {quote_identifier(table)}")
        text = response.text
        response.close()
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
    quoted = quote_identifier(table)
    where = ""
    if batch_id is not None and "_batch_id" in _ch_columns(url, table):
        where = f" WHERE `_batch_id` = {int(batch_id)}"
    body = f"SELECT * FROM {quoted}{where} FORMAT JSONEachRow"
    response = _ch_query(url, body, stream=True)
    count = 0
    try:
        for line in response.iter_lines(decode_unicode=True):
            line = (line or "").strip()
            if not line:
                continue
            yield json.loads(line)
            count += 1
            if limit is not None and count >= limit:
                return
    finally:
        # 流式响应必须关闭，否则连接泄漏
        response.close()


def count_clickhouse_rows(url: str, table: str, *, batch_id: int | None = None) -> int:
    quoted = quote_identifier(table)
    where = ""
    if batch_id is not None and "_batch_id" in _ch_columns(url, table):
        where = f" WHERE `_batch_id` = {int(batch_id)}"
    response = _ch_query(url, f"SELECT count() FROM {quoted}{where} FORMAT TSV")
    try:
        text = response.text.strip()
    finally:
        response.close()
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

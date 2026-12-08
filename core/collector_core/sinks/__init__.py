"""Sink 工厂。"""

from __future__ import annotations

from typing import Any

from .base import Sink, SinkError
from .clickhouse import ClickHouseSink
from .file import FileSink
from .mongo import MongoSink
from .sql import SQLSink

__all__ = [
    "Sink",
    "SinkError",
    "SQLSink",
    "FileSink",
    "ClickHouseSink",
    "MongoSink",
    "create_sink",
]


def create_sink(config: dict[str, Any]) -> Sink:
    dependency = config.get("dependency") or {}
    kind = config.get("kind") or dependency.get("kind")
    table = config.get("table") or "collected"
    system_values = config.get("system_values") or {}

    if kind == "file":
        directory = config.get("directory") or dependency.get("path") or "./data/files"
        return FileSink(directory, table, system_values=system_values)

    url = config.get("url")
    if kind == "clickhouse":
        return ClickHouseSink(
            url,
            table,
            write_mode=config.get("write_mode", "append"),
            primary_key=config.get("primary_key") or [],
            system_values=system_values,
        )
    if kind == "mongodb":
        return MongoSink(
            url,
            table,
            write_mode=config.get("write_mode", "upsert"),
            primary_key=config.get("primary_key") or [],
            system_values=system_values,
        )
    if not url:
        raise SinkError("缺少数据库连接串")
    return SQLSink(
        url,
        table,
        write_mode=config.get("write_mode", "append"),
        primary_key=config.get("primary_key") or [],
        system_values=system_values,
    )
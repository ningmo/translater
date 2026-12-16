"""MongoDB Sink：按主键 replace_one(upsert) 或 insert_many。"""

from __future__ import annotations

import json
from datetime import date, datetime, timezone
from typing import Any

from ..schema import TableSchema
from .base import Sink, SinkError


def _normalize(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, (dict, list, tuple)):
        return json.loads(json.dumps(value, ensure_ascii=False, default=str))
    return value


class MongoSink(Sink):
    def __init__(
        self,
        url: str,
        collection_name: str,
        *,
        write_mode: str = "upsert",
        primary_key: list[str] | None = None,
        system_values: dict[str, Any] | None = None,
    ):
        try:
            from pymongo import MongoClient
        except ImportError as exc:  # pragma: no cover
            raise SinkError("使用 MongoDB 需要安装 pymongo：pip install pymongo") from exc

        self.url = url
        self.collection_name = collection_name
        self.write_mode = write_mode
        self.primary_key = list(primary_key or [])
        self.system_values = dict(system_values or {})
        self.client = MongoClient(url, serverSelectionTimeoutMS=5000)
        self.database = self.client.get_default_database()
        self.collection = self.database[collection_name]

    def ensure_schema(self, schema: TableSchema) -> None:
        self.schema = schema
        if self.primary_key and self.write_mode == "upsert":
            self.collection.create_index([(name, 1) for name in self.primary_key], unique=True)

    def write(self, records: list[dict[str, Any]], schema: TableSchema) -> int:
        if self.schema is None:
            self.ensure_schema(schema)

        now = datetime.now(timezone.utc).replace(tzinfo=None).isoformat(timespec="seconds")
        documents = []
        for record in records:
            document = {key: _normalize(value) for key, value in record.items() if isinstance(key, str)}
            for key, value in self.system_values.items():
                document.setdefault(key, value)
            document.setdefault("_crawled_at", now)
            documents.append(document)

        if not documents:
            return 0

        if self.primary_key and self.write_mode == "upsert":
            from pymongo import ReplaceOne

            operations = []
            for document in documents:
                if any(document.get(name) is None for name in self.primary_key):
                    continue
                filter_doc = {name: document[name] for name in self.primary_key}
                operations.append(ReplaceOne(filter_doc, document, upsert=True))
            if operations:
                self.collection.bulk_write(operations, ordered=False)
            return len(documents)

        self.collection.insert_many(documents, ordered=False)
        return len(documents)

    def close(self) -> None:
        self.client.close()
"""统一的 SQLAlchemy 引擎构造。

SQLite 打开 WAL 与 busy_timeout，使「边读上游表、边写下游表」的转换任务
不会因为长读事务阻塞建表/写入。
"""

from __future__ import annotations

from sqlalchemy import create_engine, event
from sqlalchemy.engine import Engine


def create_engine_for(url: str, **kwargs) -> Engine:
    engine = create_engine(url, pool_pre_ping=True, **kwargs)
    if url.startswith("sqlite") and ":memory:" not in url and url != "sqlite://":
        @event.listens_for(engine, "connect")
        def _configure_sqlite(dbapi_connection, _record):  # pragma: no cover - 驱动回调
            cursor = dbapi_connection.cursor()
            try:
                cursor.execute("PRAGMA journal_mode=WAL")
                cursor.execute("PRAGMA busy_timeout=8000")
            finally:
                cursor.close()

    return engine
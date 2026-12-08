"""数据源连接串构造与连通性测试。"""

from __future__ import annotations

import re
import time
from typing import Any
from urllib.parse import quote_plus, urlencode

from sqlalchemy import create_engine, text

SUPPORTED_KINDS = {
    "sqlite": "SQLite（本地文件）",
    "postgresql": "PostgreSQL",
    "mysql": "MySQL / MariaDB",
    "clickhouse": "ClickHouse",
    "mongodb": "MongoDB",
    "file": "JSONL 文件目录",
}

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def normalize_table_name(name: str) -> str:
    name = (name or "").strip()
    if not name:
        raise ValueError("表名不能为空")
    if not _IDENTIFIER_RE.match(name):
        raise ValueError("表名只能包含字母、数字与下划线，且不能以数字开头")
    return name


def _quote(value: str) -> str:
    return quote_plus(value or "")


def build_connection_url(kind: str, conn: dict[str, Any], secret: str | None = None) -> str:
    """根据非敏感连接信息 + 密码构造 SQLAlchemy URL。"""
    if kind == "sqlite":
        path = (conn.get("path") or "").strip()
        if not path:
            raise ValueError("SQLite 需要填写文件路径")
        return f"sqlite:///{path}"

    if kind == "file":
        return ""

    if kind == "clickhouse":
        host = (conn.get("host") or "127.0.0.1").strip()
        port = int(conn.get("port") or 8123)
        database = (conn.get("database") or "default").strip()
        params = {"database": database}
        if conn.get("username"):
            params["user"] = str(conn["username"])
        if secret:
            params["password"] = secret
        scheme = "https" if conn.get("secure") else "http"
        return f"{scheme}://{host}:{port}/?{urlencode(params)}"

    if kind == "mongodb":
        host = (conn.get("host") or "127.0.0.1").strip()
        port = int(conn.get("port") or 27017)
        database = (conn.get("database") or "collector").strip()
        username = (conn.get("username") or "").strip()
        auth = _quote(username)
        if secret:
            auth = f"{auth}:{_quote(secret)}"
        auth_part = f"{auth}@" if auth else ""
        return f"mongodb://{auth_part}{host}:{port}/{database}"

    if kind == "postgresql":
        driver, port = "psycopg", conn.get("port") or 5432
    elif kind == "mysql":
        driver, port = "pymysql", conn.get("port") or 3306
    else:
        raise ValueError(f"暂不支持的数据源类型：{kind}")

    host = (conn.get("host") or "127.0.0.1").strip()
    database = (conn.get("database") or "").strip()
    username = (conn.get("username") or "").strip()
    if not database or not username:
        raise ValueError("需要填写数据库名与用户名")

    auth = _quote(username)
    if secret:
        auth = f"{auth}:{_quote(secret)}"
    return f"{kind}+{driver}://{auth}@{host}:{int(port)}/{database}"


def mask_url(url: str) -> str:
    """隐藏 URL 中的密码，用于返回给前端。"""
    return re.sub(r"://([^:/@]+):[^@]*@", r"://\1:***@", url)


def test_connection(url: str, *, timeout: float = 5.0) -> tuple[bool, str]:
    if not url:
        return True, "文件目录无需连接测试"
    started = time.perf_counter()

    if url.startswith("http://") or url.startswith("https://"):
        import requests

        try:
            response = requests.get(url, params={"query": "SELECT 1"}, timeout=timeout)
            if response.status_code >= 400:
                return False, f"连接失败：{response.text[:200]}"
            elapsed = int((time.perf_counter() - started) * 1000)
            return True, f"连接成功（{elapsed} ms）"
        except Exception as exc:  # noqa: BLE001
            return False, f"连接失败：{exc.__class__.__name__}: {exc}"

    if url.startswith("mongodb://"):
        try:
            import pymongo

            client = pymongo.MongoClient(url, serverSelectionTimeoutMS=int(timeout * 1000))
            client.admin.command("ping")
            client.close()
            elapsed = int((time.perf_counter() - started) * 1000)
            return True, f"连接成功（{elapsed} ms）"
        except Exception as exc:  # noqa: BLE001
            return False, f"连接失败：{exc.__class__.__name__}: {exc}"

    connect_args = {"timeout": int(timeout)} if url.startswith("sqlite") else {}
    try:
        engine = create_engine(url, pool_pre_ping=True, connect_args=connect_args)
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))
        engine.dispose()
        elapsed = int((time.perf_counter() - started) * 1000)
        return True, f"连接成功（{elapsed} ms）"
    except Exception as exc:  # noqa: BLE001 - 面向用户的连接测试
        return False, f"连接失败：{exc.__class__.__name__}: {exc}"
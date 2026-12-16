"""数据源连接串构造与连通性测试。"""

from __future__ import annotations

import re
import time
from typing import Any
from urllib.parse import quote, quote_plus, urlencode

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


def validate_table_name(name: str) -> str:
    """校验预览/导出用的表名，允许 schema.table 形式。"""
    name = (name or "").strip()
    if not name:
        raise ValueError("表名不能为空")
    if "." in name:
        schema, _, table = name.partition(".")
        if not schema or not table:
            raise ValueError("表名格式不合法（示例 schema.table）")
        if not _IDENTIFIER_RE.match(schema) or not _IDENTIFIER_RE.match(table):
            raise ValueError("表名只能包含字母、数字与下划线，且不能以数字开头")
        return name
    return normalize_table_name(name)


def _quote(value: str) -> str:
    return quote_plus(value or "")


_HOST_FORBIDDEN_RE = re.compile(r"[\s/?#@]")


def _validate_host(host: str, kind: str) -> str:
    """host 不能含 URL 结构字符或空白，防止注入到连接串里。"""
    if _HOST_FORBIDDEN_RE.search(host):
        raise ValueError(f"{kind} 的主机名含有非法字符（不允许空白与 / ? # @）")
    return host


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
        host = _validate_host((conn.get("host") or "127.0.0.1").strip(), "ClickHouse")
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
        host = _validate_host((conn.get("host") or "127.0.0.1").strip(), "MongoDB")
        port = int(conn.get("port") or 27017)
        database = (conn.get("database") or "collector").strip()
        username = (conn.get("username") or "").strip()
        auth = _quote(username)
        if secret:
            auth = f"{auth}:{_quote(secret)}"
        auth_part = f"{auth}@" if auth else ""
        return f"mongodb://{auth_part}{host}:{port}/{quote(database, safe='')}"

    if kind == "postgresql":
        driver, port = "psycopg", conn.get("port") or 5432
    elif kind == "mysql":
        driver, port = "pymysql", conn.get("port") or 3306
    else:
        raise ValueError(f"暂不支持的数据源类型：{kind}")

    host = _validate_host((conn.get("host") or "127.0.0.1").strip(), kind)
    database = (conn.get("database") or "").strip()
    username = (conn.get("username") or "").strip()
    if not database or not username:
        raise ValueError("需要填写数据库名与用户名")

    auth = _quote(username)
    if secret:
        auth = f"{auth}:{_quote(secret)}"
    return f"{kind}+{driver}://{auth}@{host}:{int(port)}/{quote(database, safe='')}"


_SECRET_QUERY_KEYS = re.compile(
    r"(password|passwd|secret|token|api_?key|access_?key)", re.IGNORECASE
)


def mask_url(url: str) -> str:
    """隐藏 URL 中的密码（userinfo 与 query 参数），用于返回给前端。"""
    masked = re.sub(r"://([^:/@]+):[^@]*@", r"://\1:***@", url)
    scheme, sep, rest = masked.partition("://")
    if not sep:
        return masked

    def _mask_query(match: "re.Match[str]") -> str:
        return match.group(1) + "=***"

    head, qsep, query = rest.partition("?")
    if qsep:
        masked_query = re.sub(
            r"([A-Za-z0-9_-]+)=[^&#]*",
            lambda m: (
                _mask_query(m)
                if _SECRET_QUERY_KEYS.search(m.group(1))
                else m.group(0)
            ),
            query,
        )
        return f"{scheme}://{head}?{masked_query}"
    return masked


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
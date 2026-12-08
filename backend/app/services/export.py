"""数据导出：CSV / Excel / JSONL / Parquet，写入对象存储并提供下载。"""

from __future__ import annotations

import csv
import io
import json
import uuid
from datetime import date, datetime
from pathlib import Path
from typing import Any, BinaryIO, Iterator

from collector_core.datasource import build_connection_url
from collector_core.read import iter_source_rows
from sqlalchemy.orm import Session

from ..models import DataSource
from ..security import decrypt_secret
from ..storage import Storage

FORMATS = ("csv", "xlsx", "jsonl", "parquet")
PREVIEW_LIMIT = 50000


class ExportError(ValueError):
    pass


def _jsonable(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat(sep=" ")
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return value


def iter_rows(data_source: DataSource, table: str, batch_id: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """从目标存储流式读取行（SQL / 文件 / ClickHouse / MongoDB）。"""
    conn = data_source.conn_json or {}
    url = ""
    directory = None
    if data_source.kind == "file":
        directory = conn.get("path")
    else:
        url = build_connection_url(
            data_source.kind, conn, decrypt_secret(data_source.secret_encrypted)
        )
    yield from iter_source_rows(
        data_source.kind,
        url=url,
        directory=directory,
        table=table,
        batch_id=batch_id,
        limit=limit,
    )


def _columns_of(rows: list[dict[str, Any]]) -> list[str]:
    columns: list[str] = []
    for row in rows:
        for key in row:
            if key not in columns:
                columns.append(key)
    return columns


def _write_csv(rows: Iterator[dict[str, Any]], handle: BinaryIO) -> int:
    text = io.TextIOWrapper(handle, encoding="utf-8-sig", newline="", errors="replace")
    writer = csv.writer(text)
    header: list[str] | None = None
    count = 0
    for row in rows:
        if header is None:
            header = _columns_of([row])
            writer.writerow(header)
        writer.writerow([row.get(column, "") for column in header])
        count += 1
    text.detach()  # 交给调用方关闭底层句柄
    return count


def _write_jsonl(rows: Iterator[dict[str, Any]], handle: BinaryIO) -> int:
    count = 0
    text = io.TextIOWrapper(handle, encoding="utf-8", errors="replace")
    for row in rows:
        text.write(json.dumps(row, ensure_ascii=False, default=str) + "\n")
        count += 1
    text.flush()
    text.detach()
    return count


def _write_xlsx(rows: Iterator[dict[str, Any]], handle: BinaryIO) -> int:
    try:
        from openpyxl import Workbook
    except ImportError as exc:
        raise ExportError("导出 Excel 需要 openpyxl：pip install openpyxl") from exc

    workbook = Workbook(write_only=True)
    sheet = workbook.create_sheet("data")
    header: list[str] | None = None
    count = 0
    for row in rows:
        if header is None:
            header = _columns_of([row])
            sheet.append(header)
        sheet.append([row.get(column, "") for column in header])
        count += 1
    workbook.save(handle)
    return count


def _write_parquet(rows: Iterator[dict[str, Any]], handle: BinaryIO) -> int:
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as exc:
        raise ExportError("导出 Parquet 需要 pyarrow：pip install pyarrow") from exc

    buffered: list[dict[str, Any]] = []
    count = 0
    for row in rows:
        buffered.append(row)
        count += 1
    if not buffered:
        raise ExportError("没有可导出的数据")

    table = pa.Table.from_pylist(buffered)
    pq.write_table(table, handle)
    return count


_WRITERS = {
    "csv": _write_csv,
    "jsonl": _write_jsonl,
    "xlsx": _write_xlsx,
    "parquet": _write_parquet,
}


def export_table(
    db: Session,
    storage: Storage,
    data_source: DataSource,
    table: str,
    *,
    fmt: str,
    batch_id: int | None = None,
    limit: int | None = None,
) -> dict[str, Any]:
    fmt = fmt.lower()
    if fmt not in FORMATS:
        raise ExportError(f"不支持的导出格式：{fmt}")

    import tempfile

    rows = iter_rows(data_source, table, batch_id, limit)
    suffix = "xlsx" if fmt == "xlsx" else fmt
    key = f"exports/{datetime.utcnow().strftime('%Y%m%d')}/{uuid.uuid4().hex}.{suffix}"

    with tempfile.TemporaryDirectory(prefix="export-") as tmp:
        tmp_path = Path(tmp) / f"export.{suffix}"
        with tmp_path.open("wb") as handle:
            count = _WRITERS[fmt](rows, handle)
        file_uri = storage.save_file(tmp_path, key)

    return {
        "file_uri": file_uri,
        "download_url": f"/api/exports/download?key={key}",
        "format": fmt,
        "rows": count,
        "file_size": storage.size(key),
    }


def export_path(storage: Storage, key: str) -> Path:
    """导出文件在本地文件系统上的路径（LocalStorage）。"""
    if not hasattr(storage, "_path"):
        raise ExportError("当前存储后端不支持直接下载，请使用本地存储")
    return storage._path(key)

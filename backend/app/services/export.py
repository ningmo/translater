"""数据导出：CSV / Excel / JSONL / Parquet，写入对象存储并提供下载。"""

from __future__ import annotations

import csv
import io
import json
import logging
import tempfile
import uuid
from pathlib import Path
from typing import Any, BinaryIO, Iterator

from collector_core.datasource import build_connection_url
from collector_core.read import iter_source_rows
from sqlalchemy.orm import Session

from ..models import Batch, DataSource, ExportJob, Task, utcnow
from ..security import decrypt_secret
from ..storage import Storage

FORMATS = ("csv", "xlsx", "jsonl", "parquet")
PREVIEW_LIMIT = 50000
logger = logging.getLogger(__name__)


class ExportError(ValueError):
    pass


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
    known: set[str] = set()
    count = 0
    for row in rows:
        if header is None:
            header = _columns_of([row])
            known = set(header)
            writer.writerow(header)
        # 后续行出现新列时动态扩展表头列集合；数据区中间不重复写表头行
        new_keys = [key for key in row if key not in known]
        if new_keys and header is not None:
            header = header + new_keys
            known.update(new_keys)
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
    known: set[str] = set()
    count = 0
    for row in rows:
        if header is None:
            header = _columns_of([row])
            known = set(header)
            sheet.append(header)
        # 后续行出现新列时动态扩展列集合；数据区中间不重复写表头行
        new_keys = [key for key in row if key not in known]
        if new_keys and header is not None:
            header = header + new_keys
            known.update(new_keys)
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

    writer = None
    columns: list[str] | None = None
    chunk: list[dict[str, Any]] = []
    count = 0

    def flush() -> None:
        nonlocal writer, count
        if not chunk:
            return
        # 固定使用首批确定的列投影对齐；后续 chunk 的新列丢弃，
        # 否则 ParquetWriter 固定 schema 下写入不同 schema 的表会崩
        chunk_columns = columns or _columns_of(chunk)
        normalized = [{column: row.get(column) for column in chunk_columns} for row in chunk]
        table = pa.Table.from_pylist(normalized)
        if writer is None:
            writer = pq.ParquetWriter(handle, table.schema)
        writer.write_table(table)
        count += len(chunk)
        chunk.clear()

    for row in rows:
        if columns is None:
            columns = list(row.keys())
        chunk.append(row)
        if len(chunk) >= 5000:
            flush()
    flush()

    if writer is None:
        raise ExportError("没有可导出的数据")
    writer.close()
    return count


_WRITERS = {
    "csv": _write_csv,
    "jsonl": _write_jsonl,
    "xlsx": _write_xlsx,
    "parquet": _write_parquet,
}


def create_export_job(db: Session, batch_id: int, fmt: str) -> ExportJob:
    fmt = fmt.lower()
    if fmt not in FORMATS:
        raise ExportError(f"不支持的导出格式：{fmt}")
    job = ExportJob(batch_id=batch_id, format=fmt, status="pending")
    db.add(job)
    db.commit()
    db.refresh(job)
    return job


def run_export_job(job_id: int, session_factory, storage: Storage, limit: int | None = None) -> None:
    """后台执行导出：流式写临时文件，再上传对象存储。"""
    db = session_factory()
    try:
        job = db.get(ExportJob, job_id)
        if job is None:
            return
        job.status = "running"
        job.error = None
        db.commit()

        batch = db.get(Batch, job.batch_id)
        if batch is None:
            raise ExportError("批次不存在")
        task = db.get(Task, batch.task_id)
        if task is None or task.data_source_id is None:
            raise ExportError("任务未配置数据源")
        data_source = db.get(DataSource, task.data_source_id)
        if data_source is None:
            raise ExportError("数据源不存在")

        table = task.target_table or f"collector_{task.id}"
        rows = iter_rows(data_source, table, batch.id, limit)
        suffix = "xlsx" if job.format == "xlsx" else job.format
        key = f"exports/{utcnow():%Y%m%d}/{uuid.uuid4().hex}.{suffix}"

        with tempfile.TemporaryDirectory(prefix="export-") as tmp:
            tmp_path = Path(tmp) / f"export.{suffix}"
            with tmp_path.open("wb") as handle:
                count = _WRITERS[job.format](rows, handle)
            job.file_uri = storage.save_file(tmp_path, key)

        job.rows = count
        job.status = "success"
        job.finished_at = utcnow()
        db.commit()
    except Exception as exc:  # noqa: BLE001 - 后台任务必须落状态
        logger.exception("导出任务 %s 失败", job_id)
        try:
            db.rollback()
        except Exception:  # noqa: BLE001
            pass
        job = db.get(ExportJob, job_id)
        if job is not None:
            job.status = "failed"
            job.error = f"{exc.__class__.__name__}: {exc}"[:2000]
            job.finished_at = utcnow()
            db.commit()
    finally:
        db.close()


def export_path(storage: Storage, key: str) -> Path:
    """导出文件在本地文件系统上的路径（LocalStorage）。"""
    if not hasattr(storage, "_path"):
        raise ExportError("当前存储后端不支持直接下载，请使用本地存储")
    return storage._path(key)

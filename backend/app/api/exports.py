"""数据导出与下载。"""

from __future__ import annotations

import urllib.parse
from pathlib import Path

from fastapi import APIRouter, Depends, HTTPException, status
from fastapi.responses import StreamingResponse
from sqlalchemy.orm import Session

from ..db import get_db
from ..models import Batch, DataSource, Task
from ..schemas import ExportOut, ExportRequest
from ..services.export import ExportError, export_table
from ..storage import Storage, get_storage_dep, key_from_uri

router = APIRouter(tags=["导出"])


@router.post("/exports", response_model=ExportOut)
def create_export(
    payload: ExportRequest,
    db: Session = Depends(get_db),
    storage: Storage = Depends(get_storage_dep),
) -> ExportOut:
    if payload.batch_id is not None:
        batch = db.get(Batch, payload.batch_id)
        if batch is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, f"批次 {payload.batch_id} 不存在")
        task = db.get(Task, batch.task_id)
    else:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "请指定 batch_id（表级导出走数据源预览）")

    if task is None or task.data_source_id is None:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "任务未配置数据源")
    data_source = db.get(DataSource, task.data_source_id)
    if data_source is None:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "数据源不存在")

    try:
        result = export_table(
            db,
            storage,
            data_source,
            task.target_table or f"collector_{task.id}",
            fmt=payload.format,
            batch_id=payload.batch_id,
            limit=payload.limit,
        )
    except ExportError as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc
    return ExportOut(**result)


@router.get("/exports/download")
def download_export(
    key: str,
    storage: Storage = Depends(get_storage_dep),
) -> StreamingResponse:
    if ".." in key or key.startswith("/"):
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "非法路径")
    if not storage.exists(key):
        raise HTTPException(status.HTTP_404_NOT_FOUND, "导出文件不存在或已过期")

    handle = storage.open(key)
    filename = Path(key).name
    suffix = Path(key).suffix.lower()

    def iter_file():
        try:
            while chunk := handle.read(262144):
                yield chunk
        finally:
            handle.close()

    media_types = {
        ".csv": "text/csv",
        ".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        ".jsonl": "application/x-ndjson",
        ".parquet": "application/octet-stream",
    }
    media_type = media_types.get(suffix, "application/octet-stream")
    quoted = urllib.parse.quote(filename)
    return StreamingResponse(
        iter_file(),
        media_type=media_type,
        headers={"Content-Disposition": f"attachment; filename*=UTF-8''{quoted}"},
    )
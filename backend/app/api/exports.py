"""数据导出与下载。"""

from __future__ import annotations

import urllib.parse
from pathlib import Path

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Request, status
from fastapi.responses import StreamingResponse
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from ..db import SessionLocal, get_db
from ..models import Batch, DataSource, ExportJob, Task
from ..schemas import ExportJobOut, ExportRequest
from ..services.export import create_export_job, run_export_job
from ..storage import Storage, get_storage_dep, key_from_uri

router = APIRouter(tags=["导出"])


def _job_out(job: ExportJob) -> ExportJobOut:
    download_url = None
    if job.status == "success" and job.file_uri:
        key = job.file_uri.split(":", 1)[-1]
        download_url = f"/api/exports/download?key={key}"
    return ExportJobOut(
        id=job.id,
        batch_id=job.batch_id,
        format=job.format,
        status=job.status,
        rows=job.rows,
        file_uri=job.file_uri,
        download_url=download_url,
        error=job.error,
        created_at=job.created_at,
        finished_at=job.finished_at,
    )


@router.post("/exports", response_model=ExportJobOut, status_code=status.HTTP_200_OK)
def create_export(
    payload: ExportRequest,
    background_tasks: BackgroundTasks,
    request: Request,
    db: Session = Depends(get_db),
    storage: Storage = Depends(get_storage_dep),
) -> ExportJobOut:
    if payload.batch_id is None:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "请指定 batch_id（表级导出走数据源预览）")
    batch = db.get(Batch, payload.batch_id)
    if batch is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"批次 {payload.batch_id} 不存在")
    task = db.get(Task, batch.task_id)
    if task is None or task.data_source_id is None:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "任务未配置数据源")

    try:
        job = create_export_job(db, batch.id, payload.format)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc

    factory = getattr(request.app.state, "session_factory", SessionLocal)
    if payload.wait:
        run_export_job(job.id, factory, storage, limit=payload.limit)
        db.refresh(job)
    else:
        background_tasks.add_task(run_export_job, job.id, factory, storage, limit=payload.limit)
    return _job_out(job)


@router.get("/exports/jobs/{job_id}", response_model=ExportJobOut)
def get_export(job_id: int, db: Session = Depends(get_db)) -> ExportJobOut:
    job = db.get(ExportJob, job_id)
    if job is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"导出任务 {job_id} 不存在")
    return _job_out(job)


@router.get("/exports/download")
def download_export(
    key: str,
    db: Session = Depends(get_db),
    storage: Storage = Depends(get_storage_dep),
) -> StreamingResponse:
    # 严格校验：只允许 exports/ 前缀下的相对路径
    if not key.startswith("exports/") or not key[len("exports/"):]:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "非法路径")
    if any(marker in key for marker in ("..", "\\", ":")):
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "非法路径")
    if key != key.replace("\\", "/") or Path(key).is_absolute():
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "非法路径")
    # 拒绝控制字符与空字节，防止日志/存储层注入
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in key):
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "非法路径")
    # 必须精确对应一条真实存在的导出任务，防止越权遍历存储
    referenced = db.scalar(
        select(func.count()).select_from(ExportJob).where(ExportJob.file_uri == storage.uri(key))
    )
    if not referenced:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "导出文件不存在或已过期")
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
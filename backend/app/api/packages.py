"""任务包：上传、校验、列表、下载、删除。"""

from __future__ import annotations

import hmac
import re
import tempfile
import urllib.parse
from pathlib import Path

from fastapi import APIRouter, Depends, File, HTTPException, Query, Request, UploadFile, status
from fastapi.responses import StreamingResponse
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from ..config import settings
from ..models import utcnow
from ..security import sign_checksum
from ..db import get_db
from ..models import Task, TaskPackage
from ..schemas import ManifestPreview, PackageList, PackageOut
from ..services.packages import (
    PackageConflictError,
    PackageImportError,
    sha256_of,
    spool_upload,
    import_package,
    inspect_archive,
    to_out,
)
from ..storage import Storage, get_storage_dep, key_from_uri

router = APIRouter(prefix="/packages", tags=["任务包"])


def _get_package(db: Session, package_id: int) -> TaskPackage:
    package = db.get(TaskPackage, package_id)
    if package is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"任务包 {package_id} 不存在")
    return package


@router.get("", response_model=PackageList)
def list_packages(
    q: str | None = Query(default=None, description="按名称模糊搜索"),
    limit: int = Query(default=20, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db),
) -> PackageList:
    stmt = select(TaskPackage)
    if q:
        stmt = stmt.where(TaskPackage.name.ilike(f"%{q}%"))

    total = db.scalar(select(func.count()).select_from(stmt.subquery())) or 0
    packages = db.scalars(
        stmt.order_by(TaskPackage.created_at.desc(), TaskPackage.id.desc())
        .limit(limit)
        .offset(offset)
    ).all()
    return PackageList(total=total, items=[to_out(p) for p in packages])


@router.post("/inspect", response_model=ManifestPreview)
def inspect_package(file: UploadFile = File(...)) -> ManifestPreview:
    """上传前预览：解包校验 manifest，不落库。"""
    with tempfile.TemporaryDirectory(prefix="pkg-preview-") as tmp:
        zip_path = Path(tmp) / "preview.zip"
        try:
            size = spool_upload(file, zip_path, settings.max_upload_bytes)
            manifest, file_count = inspect_archive(zip_path)
        except PackageImportError as exc:
            detail = {"message": str(exc), "errors": exc.errors} if exc.errors else str(exc)
            raise HTTPException(status.HTTP_400_BAD_REQUEST, detail) from exc
        summary = manifest.to_summary()
        return ManifestPreview(
            name=manifest.name,
            version=manifest.version,
            type=manifest.type,
            description=manifest.description,
            params=summary["params"],
            limits=summary["limits"],
            output=summary["output"],
            checksum=sha256_of(zip_path),
            file_size=size,
            file_count=file_count,
        )


@router.post("", response_model=PackageOut, status_code=status.HTTP_201_CREATED)
def upload_package(
    file: UploadFile = File(...),
    db: Session = Depends(get_db),
    storage: Storage = Depends(get_storage_dep),
) -> PackageOut:
    try:
        package = import_package(db, storage, file, max_bytes=settings.max_upload_bytes)
    except PackageConflictError as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc
    except PackageImportError as exc:
        detail = {"message": str(exc), "errors": exc.errors} if exc.errors else str(exc)
        raise HTTPException(status.HTTP_400_BAD_REQUEST, detail) from exc
    return PackageOut(**to_out(package))


def _require_admin(request: Request) -> None:
    if not settings.rbac_enabled:
        return
    role = getattr(request.state, "role", None)
    if role != "admin":
        raise HTTPException(status.HTTP_403_FORBIDDEN, "需要管理员权限")


@router.post("/{package_id}/approve", response_model=PackageOut)
def approve_package(package_id: int, request: Request, db: Session = Depends(get_db)) -> PackageOut:
    _require_admin(request)
    package = _get_package(db, package_id)
    package.status = "approved"
    package.approved_at = utcnow()
    package.approved_by = getattr(request.state, "actor", None) or "token"
    package.signature = sign_checksum(package.checksum)
    db.commit()
    db.refresh(package)
    return PackageOut(**to_out(package))


@router.post("/{package_id}/reject", response_model=PackageOut)
def reject_package(package_id: int, request: Request, db: Session = Depends(get_db)) -> PackageOut:
    _require_admin(request)
    package = _get_package(db, package_id)
    package.status = "rejected"
    package.approved_at = None
    package.approved_by = getattr(request.state, "actor", None) or "token"
    package.signature = None
    db.commit()
    db.refresh(package)
    return PackageOut(**to_out(package))


@router.get("/{package_id}", response_model=PackageOut)
def get_package(package_id: int, db: Session = Depends(get_db)) -> PackageOut:
    return PackageOut(**to_out(_get_package(db, package_id)))


@router.get("/{package_id}/download")
def download_package(
    package_id: int,
    db: Session = Depends(get_db),
    storage: Storage = Depends(get_storage_dep),
) -> StreamingResponse:
    package = _get_package(db, package_id)
    key = key_from_uri(package.file_uri)
    handle = storage.open(key)

    def iter_file():
        try:
            while chunk := handle.read(262144):
                yield chunk
        finally:
            handle.close()

    filename = f"{package.name}-{package.version}.zip"
    # ASCII filename 清洗掉引号/控制字符/非 ASCII，防止 header 注入；原名保留在 filename*
    ascii_name = re.sub(r"[^A-Za-z0-9._-]", "_", filename) or "package.zip"
    quoted = urllib.parse.quote(filename)
    return StreamingResponse(
        iter_file(),
        media_type="application/zip",
        headers={
            "Content-Disposition": (
                f"attachment; filename=\"{ascii_name}\"; filename*=UTF-8''{quoted}"
            )
        },
    )


@router.delete("/{package_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_package(
    package_id: int,
    db: Session = Depends(get_db),
    storage: Storage = Depends(get_storage_dep),
) -> None:
    package = _get_package(db, package_id)
    refs = db.scalar(select(func.count()).select_from(Task).where(Task.package_id == package_id))
    if refs:
        raise HTTPException(status.HTTP_409_CONFLICT, "已有任务引用该任务包，无法删除")

    db.delete(package)
    db.commit()
    try:
        storage.delete(key_from_uri(package.file_uri))
    except Exception:  # 对象存储清理失败不影响元数据删除
        pass
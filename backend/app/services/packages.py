"""任务包上传：解包、校验 manifest、去重、存对象存储。"""

from __future__ import annotations

import hashlib
import stat
import tempfile
import zipfile
from pathlib import Path
from typing import Any

from fastapi import UploadFile
from sqlalchemy import select
from sqlalchemy.orm import Session

from collector_sdk.manifest import Manifest, ManifestError, load_manifest, parse_manifest

from ..config import settings
from ..models import TaskPackage, utcnow
from ..storage import Storage

MAX_FILES = 2000
MAX_TOTAL_UNCOMPRESSED = 200 * 1024 * 1024


class PackageImportError(ValueError):
    """压缩包或 manifest 不合法（400）。"""

    def __init__(self, message: str, *, errors: list[str] | None = None):
        super().__init__(message)
        self.errors = errors or []


class PackageConflictError(ValueError):
    """同名同版本的任务包已存在（409）。"""


def spool_upload(upload: UploadFile, dest: Path, max_bytes: int) -> int:
    total = 0
    with dest.open("wb") as fh:
        while True:
            chunk = upload.file.read(262144)
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                raise PackageImportError(f"文件超过大小上限 {max_bytes // (1024 * 1024)} MB")
            fh.write(chunk)
    if total == 0:
        raise PackageImportError("上传的文件为空")
    return total


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def safe_extract(zf: zipfile.ZipFile, dest: Path) -> int:
    """防止 zip-slip、符号链接与压缩炸弹，返回文件数。

    逐条目流式解压并统计实际字节数（防 header 伪造），拒绝链接条目。
    """
    dest = dest.resolve()
    infos = [info for info in zf.infolist() if not info.is_dir()]
    if len(infos) > MAX_FILES:
        raise PackageImportError(f"压缩包内文件数超过上限 {MAX_FILES}")

    total_size = 0
    for info in infos:
        target = (dest / info.filename).resolve()
        try:
            target.relative_to(dest)
        except ValueError as exc:
            raise PackageImportError(f"压缩包包含非法路径：{info.filename}") from exc
        # 拒绝符号链接条目（外部属性 S_IFLNK = 0o120000）以及已存在的链接目标
        mode = stat.S_IFMT(info.external_attr >> 16)
        if mode == stat.S_IFLNK:
            raise PackageImportError(f"压缩包不支持符号链接条目：{info.filename}")

    for info in infos:
        target = (dest / info.filename).resolve()
        try:
            target.relative_to(dest)
        except ValueError as exc:
            raise PackageImportError(f"压缩包包含非法路径：{info.filename}") from exc
        target.parent.mkdir(parents=True, exist_ok=True)
        # 逐块流式写入，统计实际字节数
        with zf.open(info) as source, open(target, "wb") as output:
            while chunk := source.read(262144):
                output.write(chunk)
                total_size += len(chunk)
                if total_size > MAX_TOTAL_UNCOMPRESSED:
                    raise PackageImportError("压缩包解压后体积过大")
    return len(infos)


def find_manifest(root: Path) -> Path:
    root = root.resolve()
    direct = root / "manifest.yaml"
    if direct.is_file():
        return direct
    direct = root / "manifest.yml"
    if direct.is_file():
        return direct

    candidates = sorted(root.glob("*/manifest.yaml")) + sorted(root.glob("*/*/manifest.yaml"))
    if len(candidates) == 1:
        return candidates[0]
    if len(candidates) > 1:
        raise PackageImportError(
            "压缩包内存在多个 manifest.yaml，请将任务包放在压缩包根目录"
        )
    raise PackageImportError("压缩包内未找到 manifest.yaml")


def load_manifest_from_bytes(path: Path) -> Manifest:
    try:
        return load_manifest(path)
    except ManifestError as exc:
        raise PackageImportError("manifest 校验失败", errors=exc.errors) from exc


def inspect_archive(zip_path: Path) -> tuple[Manifest, int]:
    """解包并校验，返回 (manifest, 文件数)，不写入数据库与对象存储。"""
    if not zipfile.is_zipfile(zip_path):
        raise PackageImportError("文件不是合法的 zip 压缩包")
    with tempfile.TemporaryDirectory(prefix="pkg-inspect-") as tmp:
        dest = Path(tmp)
        try:
            with zipfile.ZipFile(zip_path) as zf:
                file_count = safe_extract(zf, dest)
        except zipfile.BadZipFile as exc:
            raise PackageImportError("压缩包损坏或格式不支持") from exc
        manifest_path = find_manifest(dest)
        manifest = load_manifest_from_bytes(manifest_path)
        return manifest, file_count


def import_package(
    db: Session,
    storage: Storage,
    upload: UploadFile,
    *,
    max_bytes: int,
) -> TaskPackage:
    filename = upload.filename or ""
    if not filename.lower().endswith(".zip"):
        raise PackageImportError("请上传 .zip 格式的任务包")

    with tempfile.TemporaryDirectory(prefix="pkg-upload-") as tmp:
        tmp_dir = Path(tmp)
        zip_path = tmp_dir / "upload.zip"
        file_size = spool_upload(upload, zip_path, max_bytes)
        checksum = sha256_of(zip_path)

        manifest, _ = inspect_archive(zip_path)

        existing = db.scalar(
            select(TaskPackage).where(
                TaskPackage.name == manifest.name,
                TaskPackage.version == manifest.version,
            )
        )
        if existing is not None:
            raise PackageConflictError(
                f"任务包 {manifest.name} v{manifest.version} 已存在（id={existing.id}）"
            )

        key = f"packages/{manifest.name}/{manifest.version}/{checksum[:12]}.zip"
        file_uri = storage.save_file(zip_path, key)

    auto_approved = not settings.rbac_enabled
    package = TaskPackage(
        name=manifest.name,
        version=manifest.version,
        type=manifest.type,
        description=manifest.description,
        entry=manifest.entry,
        manifest=manifest.raw,
        file_uri=file_uri,
        file_size=file_size,
        checksum=checksum,
        status="approved" if auto_approved else "pending",
        approved_at=utcnow() if auto_approved else None,
        approved_by="auto" if auto_approved else None,
    )
    db.add(package)
    db.commit()
    db.refresh(package)
    return package


def package_summary(package: TaskPackage) -> dict[str, Any]:
    """从已存的 manifest 原文还原 {params, limits, output}；异常时降级为空。"""
    raw = package.manifest or {}
    try:
        return parse_manifest(raw, strict=False).to_summary()
    except ManifestError:
        return {"params": [], "limits": {}, "output": {}}


def to_out(package: TaskPackage) -> dict[str, Any]:
    summary = package_summary(package)
    return {
        "id": package.id,
        "name": package.name,
        "version": package.version,
        "type": package.type,
        "description": package.description,
        "entry": package.entry,
        "checksum": package.checksum,
        "file_size": package.file_size,
        "file_uri": package.file_uri,
        "params": summary.get("params", []),
        "limits": summary.get("limits", {}),
        "output": summary.get("output", {}),
        "status": package.status,
        "approved_at": package.approved_at,
        "approved_by": package.approved_by,
        "signature": package.signature,
        "created_at": package.created_at,
        "updated_at": package.updated_at,
    }
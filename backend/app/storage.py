"""对象存储抽象：本地目录或 MinIO / S3。"""

from __future__ import annotations

import shutil
from abc import ABC, abstractmethod
import logging
from functools import lru_cache
from pathlib import Path
from typing import BinaryIO

from .config import settings

logger = logging.getLogger(__name__)


class StorageError(RuntimeError):
    pass


def key_from_uri(uri: str) -> str:
    """``local:packages/x.zip`` -> ``packages/x.zip``"""
    _, sep, key = uri.partition(":")
    return key if sep else uri


class Storage(ABC):
    scheme: str = ""

    @abstractmethod
    def save_file(self, src: Path, key: str) -> str: ...

    @abstractmethod
    def open(self, key: str) -> BinaryIO: ...

    @abstractmethod
    def delete(self, key: str) -> None: ...

    @abstractmethod
    def exists(self, key: str) -> bool: ...

    @abstractmethod
    def size(self, key: str) -> int: ...

    def uri(self, key: str) -> str:
        return f"{self.scheme}:{key}"


class LocalStorage(Storage):
    scheme = "local"

    def __init__(self, root: str | Path):
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)

    def _path(self, key: str) -> Path:
        path = (self.root / key).resolve()
        try:
            path.relative_to(self.root)
        except ValueError as exc:
            raise StorageError(f"非法存储路径：{key}") from exc
        return path

    def save_file(self, src: Path, key: str) -> str:
        dest = self._path(key)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src, dest)
        return self.uri(key)

    def open(self, key: str) -> BinaryIO:
        path = self._path(key)
        if not path.exists():
            raise StorageError(f"文件不存在：{key}")
        return path.open("rb")

    def delete(self, key: str) -> None:
        path = self._path(key)
        if path.exists():
            path.unlink()

    def exists(self, key: str) -> bool:
        return self._path(key).exists()

    def size(self, key: str) -> int:
        return self._path(key).stat().st_size


class S3Storage(Storage):
    """MinIO / S3 兼容对象存储。"""

    scheme = "s3"

    def __init__(self) -> None:
        try:
            import boto3
        except ImportError as exc:  # pragma: no cover
            raise StorageError("使用 S3 存储需要安装 boto3") from exc

        self.bucket = settings.s3_bucket
        self.client = boto3.client(
            "s3",
            endpoint_url=settings.s3_endpoint,
            aws_access_key_id=settings.s3_access_key,
            aws_secret_access_key=settings.s3_secret_key,
            region_name=settings.s3_region,
        )
        self._ensure_bucket()

    def _ensure_bucket(self) -> None:
        """桶不存在时自动创建；无权限时只记日志，交由初始化流程处理。"""
        try:
            self.client.head_bucket(Bucket=self.bucket)
        except Exception:  # noqa: BLE001
            try:
                self.client.create_bucket(Bucket=self.bucket)
            except Exception as exc:  # noqa: BLE001
                logger.warning("无法确认/创建 S3 桶 %s：%s", self.bucket, exc)

    def save_file(self, src: Path, key: str) -> str:
        self.client.upload_file(str(src), self.bucket, key)
        return self.uri(key)

    def open(self, key: str) -> BinaryIO:
        obj = self.client.get_object(Bucket=self.bucket, Key=key)
        return obj["Body"]

    def delete(self, key: str) -> None:
        self.client.delete_object(Bucket=self.bucket, Key=key)

    def exists(self, key: str) -> bool:  # pragma: no cover - 依赖真实 S3
        try:
            self.client.head_object(Bucket=self.bucket, Key=key)
            return True
        except self.client.exceptions.ClientError:
            return False

    def size(self, key: str) -> int:  # pragma: no cover - 依赖真实 S3
        response = self.client.head_object(Bucket=self.bucket, Key=key)
        return int(response.get("ContentLength") or 0)


@lru_cache
def get_storage() -> Storage:
    if settings.storage_backend == "s3":
        return S3Storage()
    return LocalStorage(settings.storage_local_root)


def get_storage_dep() -> Storage:
    """FastAPI 依赖，便于测试时覆盖。"""
    return get_storage()
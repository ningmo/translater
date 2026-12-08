"""任务包解压工具（Worker 与试运行共用）。"""

from __future__ import annotations

import zipfile
from pathlib import Path


class PackageError(ValueError):
    pass


def extract_zip(zip_path: str | Path, dest: str | Path) -> None:
    dest_path = Path(dest).resolve()
    with zipfile.ZipFile(zip_path) as archive:
        for info in archive.infolist():
            target = (dest_path / info.filename).resolve()
            try:
                target.relative_to(dest_path)
            except ValueError as exc:
                raise PackageError(f"压缩包包含非法路径：{info.filename}") from exc
        archive.extractall(dest_path)


def find_manifest(root: str | Path) -> Path:
    root = Path(root)
    for name in ("manifest.yaml", "manifest.yml"):
        candidate = root / name
        if candidate.is_file():
            return candidate
    candidates = sorted(root.glob("*/manifest.yaml")) + sorted(root.glob("*/manifest.yml"))
    if len(candidates) == 1:
        return candidates[0]
    if len(candidates) > 1:
        raise PackageError("压缩包内存在多个 manifest.yaml")
    raise PackageError("压缩包内未找到 manifest.yaml")
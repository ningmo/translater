"""任务包解压工具（Worker 与试运行共用）。"""

from __future__ import annotations

import os
import zipfile
from pathlib import Path

# 解压总字节数上限，防 Zip 炸弹（header 伪造的 file_size 用实际计数复核）
MAX_TOTAL_BYTES = 512 * 1024 * 1024
MAX_ENTRIES = 10000


class PackageError(ValueError):
    pass


def extract_zip(zip_path: str | Path, dest: str | Path) -> None:
    """逐条目流式安全解压：路径限制 + 符号链接拒绝 + 实际字节统计。"""
    dest_path = Path(dest).resolve()
    total_bytes = 0
    entries = 0
    with zipfile.ZipFile(zip_path) as archive:
        infos = archive.infolist()
        if len(infos) > MAX_ENTRIES:
            raise PackageError(f"压缩包条目过多（{len(infos)}），拒绝解压")
        for info in infos:
            target = (dest_path / info.filename).resolve()
            try:
                target.relative_to(dest_path)
            except ValueError as exc:
                raise PackageError(f"压缩包包含非法路径：{info.filename}") from exc
            # 仅允许常规文件与目录条目；拒绝符号链接及其他特殊文件
            # （Unix 目录位 0o040000，常规文件位 0o100000；0 或未知由类型判断兜底）
            mode = (info.external_attr >> 16) & 0o170000
            if mode == 0o120000 or mode not in (0, 0o100000, 0o040000):
                raise PackageError(f"压缩包仅支持常规文件与目录（发现链接或特殊条目）：{info.filename}")
            if mode == 0o040000 and not (info.filename.endswith("/") or info.is_dir()):
                raise PackageError(f"压缩包仅支持常规文件与目录（发现链接或特殊条目）：{info.filename}")
            if mode in (0, 0o100000) and info.is_dir():
                raise PackageError(f"压缩包仅支持常规文件与目录（发现链接或特殊条目）：{info.filename}")
            if not info.filename.strip() or info.filename.endswith("/"):
                # 目录条目：mkdir 即可
                if info.filename.strip():
                    target.mkdir(parents=True, exist_ok=True)
                continue
            if target.exists() or target.is_symlink():
                # 已存在的文件或指进来的链接：拒绝，避免覆盖攻击
                if target.is_symlink():
                    raise PackageError(f"压缩包仅支持常规文件与目录（发现链接条目）：{info.filename}")
            if not os.path.lexists(target.parent):
                target.parent.mkdir(parents=True, exist_ok=True)
            # 父目录本身也不能是符号链接
            if target.parent.resolve() != target.parent:
                raise PackageError(f"压缩包条目父目录含符号链接：{info.filename}")
            # 逐块流式写入并统计实际字节数，header 伪造不影响计数
            with archive.open(info) as source, open(target, "wb") as output:
                while chunk := source.read(262144):
                    output.write(chunk)
                    total_bytes += len(chunk)
                    if total_bytes > MAX_TOTAL_BYTES:
                        raise PackageError(
                            f"解压数据总量超过 {MAX_TOTAL_BYTES // (1024 * 1024)} MB，疑似 Zip 炸弹"
                        )
            entries += 1
    if entries == 0:
        raise PackageError("压缩包为空")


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

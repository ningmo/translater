"""package.py 解压安全回归：Unix 目录位、符号链接与特殊条目。"""

from __future__ import annotations

import zipfile
from pathlib import Path

import pytest

from collector_core.package import PackageError, extract_zip, find_manifest


def _make_zip(tmp_path: Path, entries: list[tuple[str, bytes, int]]) -> Path:
    """entries: (filename, data, external_attr_high16)。"""
    zip_path = tmp_path / "pkg.zip"
    with zipfile.ZipFile(zip_path, "w") as zf:
        for name, data, mode in entries:
            info = zipfile.ZipInfo(name)
            info.external_attr = (mode << 16) | 0o644
            zf.writestr(info, data)
    return zip_path


MANIFEST = b"name: t\nversion: 1.0.0\ntype: crawler\nentry: main:Task\n"
MAIN = b"from collector_sdk import Crawler\nclass Task(Crawler):\n    def run(self, ctx, params, checkpoint):\n        return\n"


def test_regular_file_entries_accepted(tmp_path):
    zip_path = _make_zip(
        tmp_path,
        [
            ("manifest.yaml", MANIFEST, 0o100000),
            ("main.py", MAIN, 0o100000),
            ("dir/sub.txt", b"x", 0o100000),
        ],
    )
    dest = tmp_path / "out"
    extract_zip(zip_path, dest)
    assert (dest / "manifest.yaml").read_bytes() == MANIFEST
    assert (dest / "dir" / "sub.txt").exists()


def test_unix_dir_mode_accepted(tmp_path):
    """目录位 0o040000 的条目（含末尾斜杠与 is_dir() 形式）不再被误拒。"""
    zip_path = _make_zip(
        tmp_path,
        [
            ("manifest.yaml", MANIFEST, 0o100000),
            ("main.py", MAIN, 0o100000),
            ("data/", b"", 0o040000),
            ("data/inner.txt", b"hello", 0o100000),
        ],
    )
    dest = tmp_path / "out"
    extract_zip(zip_path, dest)
    assert (dest / "data" / "inner.txt").read_bytes() == b"hello"


def test_symlink_entry_rejected(tmp_path):
    zip_path = _make_zip(
        tmp_path,
        [
            ("manifest.yaml", MANIFEST, 0o100000),
            ("main.py", MAIN, 0o100000),
            ("evil", b"/etc/passwd", 0o120000),
        ],
    )
    with pytest.raises(PackageError, match="链接或特殊条目"):
        extract_zip(zip_path, tmp_path / "out")


def test_special_file_modes_rejected(tmp_path):
    for mode in (0o010000, 0o020000, 0o060000, 0o140000):
        zip_path = _make_zip(
            tmp_path,
            [
                ("manifest.yaml", MANIFEST, 0o100000),
                ("main.py", MAIN, 0o100000),
                ("weird", b"", mode),
            ],
        )
        with pytest.raises(PackageError):
            extract_zip(zip_path, tmp_path / f"out-{mode:06o}")


def test_dir_mode_on_file_content_rejected(tmp_path):
    """目录位但条目名不是目录：拒绝。"""
    zip_path = _make_zip(
        tmp_path,
        [
            ("manifest.yaml", MANIFEST, 0o100000),
            ("main.py", MAIN, 0o100000),
            ("not-a-dir", b"data", 0o040000),
        ],
    )
    with pytest.raises(PackageError):
        extract_zip(zip_path, tmp_path / "out")


def test_file_mode_on_dir_entry_rejected(tmp_path):
    """常规文件位但 ZipFile 判定为目录（末尾斜杠）：拒绝。"""
    zip_path = _make_zip(
        tmp_path,
        [
            ("manifest.yaml", MANIFEST, 0o100000),
            ("main.py", MAIN, 0o100000),
            ("dir/", b"", 0o100000),
        ],
    )
    with pytest.raises(PackageError):
        extract_zip(zip_path, tmp_path / "out")


def test_find_manifest_root_and_subdir(tmp_path):
    root = tmp_path / "pkg"
    (root / "sub").mkdir(parents=True)
    (root / "manifest.yaml").write_bytes(MANIFEST)
    assert find_manifest(root) == root / "manifest.yaml"

    root2 = tmp_path / "pkg2"
    (root2 / "sub").mkdir(parents=True)
    (root2 / "sub" / "manifest.yml").write_bytes(MANIFEST)
    assert find_manifest(root2) == root2 / "sub" / "manifest.yml"

    root3 = tmp_path / "pkg3"
    root3.mkdir()
    with pytest.raises(PackageError):
        find_manifest(root3)

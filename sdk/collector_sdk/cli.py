"""collector 命令行：本地校验、试跑与打包任务。"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
import zipfile
from pathlib import Path
from typing import Any

from .errors import CollectorError
from .manifest import Manifest, ManifestError, load_manifest
from .runner import load_package, run_crawler

_IGNORED_DIRS = {"__pycache__", ".git", ".venv", ".idea", ".vscode", ".pytest_cache"}
_IGNORED_SUFFIXES = {".pyc", ".pyo"}


def _setup_streams() -> None:
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[attr-defined]
        except (AttributeError, ValueError):  # pragma: no cover
            pass


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="collector", description="采集平台任务包本地工具")
    sub = parser.add_subparsers(dest="command", required=True)

    p_validate = sub.add_parser("validate", help="校验 manifest.yaml")
    p_validate.add_argument("package", help="任务包目录")
    p_validate.add_argument(
        "--check-import",
        action="store_true",
        help="同时尝试导入任务类，检查 entry 是否可用",
    )

    p_run = sub.add_parser("run", help="本地试跑采集任务")
    p_run.add_argument("package", help="任务包目录")
    p_run.add_argument("--params", default="{}", help="任务参数 JSON")
    p_run.add_argument("--limit", type=int, default=None, help="最多产出多少条记录")
    p_run.add_argument("--out", default=None, help="输出 JSONL 文件；不填只统计条数")
    p_run.add_argument("--checkpoint-file", default=None, help="断点文件路径（可续跑）")
    p_run.add_argument("--log-level", default="INFO")

    p_pack = sub.add_parser("pack", help="打包任务包为 zip")
    p_pack.add_argument("package", help="任务包目录")
    p_pack.add_argument("-o", "--out", required=True, help="输出 zip 路径")

    return parser


def _print_manifest(manifest: Manifest) -> None:
    print(f"OK  {manifest.name} v{manifest.version} ({manifest.type})")
    print(f"    entry: {manifest.entry}")
    if manifest.description:
        print(f"    {manifest.description}")
    limits = manifest.limits.to_dict()
    if any(v is not None for v in limits.values()):
        print(f"    limits: {json.dumps(limits, ensure_ascii=False)}")
    if manifest.output.primary_key:
        print(f"    主键: {', '.join(manifest.output.primary_key)}")
    if manifest.params:
        print("    参数:")
        for p in manifest.params:
            flags = []
            if p.required:
                flags.append("必填")
            if p.multiple:
                flags.append("多选")
            if p.splittable:
                flags.append("可拆分")
            suffix = f"  [{', '.join(flags)}]" if flags else ""
            print(f"      - {p.name}: {p.type}{suffix}")


def _cmd_validate(args: argparse.Namespace) -> int:
    manifest = load_manifest(args.package)
    if args.check_import:
        load_package(args.package)
    _print_manifest(manifest)
    return 0


def _cmd_run(args: argparse.Namespace) -> int:
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    logger = logging.getLogger("collector")

    try:
        params = json.loads(args.params)
    except json.JSONDecodeError as exc:
        print(f"params 不是合法 JSON：{exc}", file=sys.stderr)
        return 2
    if not isinstance(params, dict):
        print("params 必须是 JSON 对象", file=sys.stderr)
        return 2

    manifest, agent = load_package(args.package)

    checkpoint_path = Path(args.checkpoint_file).resolve() if args.checkpoint_file else None
    checkpoint: dict[str, Any] | None = None
    if checkpoint_path and checkpoint_path.exists():
        checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8"))
        print(f"从断点继续：{checkpoint}")

    def save_checkpoint(data: dict[str, Any]) -> None:
        if checkpoint_path is not None:
            checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
            checkpoint_path.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")

    out_handle = open(args.out, "w", encoding="utf-8") if args.out else None
    started = time.perf_counter()

    def on_record(record: dict[str, Any]) -> None:
        if out_handle is not None:
            out_handle.write(json.dumps(record, ensure_ascii=False) + "\n")

    try:
        total = run_crawler(
            agent,
            manifest,
            params,
            limit=args.limit,
            checkpoint=checkpoint,
            checkpoint_saver=save_checkpoint,
            progress_cb=lambda p: logger.info("进度：%s/%s", p["done"], p["total"] or "?"),
            on_record=on_record,
            logger=logger,
        )
    finally:
        if out_handle is not None:
            out_handle.close()

    elapsed = time.perf_counter() - started
    target = f"，已写入 {args.out}" if args.out else ""
    print(f"完成：{total} 条记录，耗时 {elapsed:.1f}s{target}")
    return 0


def _cmd_pack(args: argparse.Namespace) -> int:
    package_dir = Path(args.package).resolve()
    out_path = Path(args.out).resolve()
    if not (package_dir / "manifest.yaml").exists():
        print(f"任务包根目录缺少 manifest.yaml：{package_dir}", file=sys.stderr)
        return 1

    out_path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with zipfile.ZipFile(out_path, "w", zipfile.ZIP_DEFLATED) as zf:
        for path in sorted(package_dir.rglob("*")):
            if path.is_dir():
                continue
            rel = path.relative_to(package_dir)
            if any(part in _IGNORED_DIRS for part in rel.parts):
                continue
            if path.suffix in _IGNORED_SUFFIXES:
                continue
            zf.write(path, rel.as_posix())
            count += 1
    print(f"已打包 {count} 个文件 -> {out_path}")
    return 0


def main(argv: list[str] | None = None) -> int:
    _setup_streams()
    parser = build_parser()
    args = parser.parse_args(argv)

    handlers = {
        "validate": _cmd_validate,
        "run": _cmd_run,
        "pack": _cmd_pack,
    }

    try:
        return handlers[args.command](args)
    except ManifestError as exc:
        print(str(exc), file=sys.stderr)
        return 1
    except CollectorError as exc:
        print(f"执行失败：{exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("已中断", file=sys.stderr)
        return 130


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
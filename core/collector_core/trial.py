"""在独立进程中试运行任务包，输出样例记录与推断的 schema。

用法：``python -m collector_core.trial <job.json> <out.json>``

job.json: {"zip": "...", "params": {...}, "limit": 10}
"""

from __future__ import annotations

import json
import sys
import tempfile
import traceback
from pathlib import Path
from typing import Any

from .package import extract_zip, find_manifest


def run(job: dict[str, Any]) -> dict[str, Any]:
    from collector_sdk.context import Context
    from collector_sdk.manifest import load_manifest
    from collector_sdk.runner import import_entry

    from .schema import infer_schema

    limit = int(job.get("limit") or 10)
    params = job.get("params") or {}

    with tempfile.TemporaryDirectory(prefix="trial-") as tmp:
        workdir = Path(tmp)
        extract_zip(job["zip"], workdir)
        manifest = load_manifest(find_manifest(workdir))
        agent = import_entry(workdir, manifest.entry)

        ctx = Context(
            params,
            task_name=manifest.name,
            max_results_per_query=manifest.limits.max_results_per_query,
        )
        records: list[dict[str, Any]] = []
        for record in agent.run(ctx, params, None):
            if not isinstance(record, dict):
                raise RuntimeError(f"记录必须是 dict，实际为 {type(record).__name__}")
            records.append(record)
            if len(records) >= limit:
                break

    schema = infer_schema(records, primary_key=manifest.output.primary_key)
    return {
        "records": records[:limit],
        "schema_def": schema.to_dict(),
        "sampled": len(records),
        "package": {"name": manifest.name, "version": manifest.version},
    }


def main(argv: list[str] | None = None) -> int:
    argv = argv or sys.argv
    if len(argv) < 3:
        print("usage: python -m collector_core.trial <job.json> <out.json>", file=sys.stderr)
        return 2

    job = json.loads(Path(argv[1]).read_text(encoding="utf-8"))
    out_path = Path(argv[2])
    try:
        result = run(job)
        code = 0
    except BaseException as exc:  # noqa: BLE001 - 把任务代码的任意异常带回父进程
        result = {
            "error": f"{exc.__class__.__name__}: {exc}",
            "traceback": traceback.format_exc(),
        }
        code = 1
    out_path.write_text(json.dumps(result, ensure_ascii=False, default=str), encoding="utf-8")
    return code


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
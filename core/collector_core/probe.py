"""在独立进程中调用任务代码的 ``count()``，供拆分器估算结果数。

用法：``python -m collector_core.probe <job.json> <out.json>``
job.json: {"zip": "...", "params": {...}}
out.json: {"supported": true, "count": 1234} 或 {"supported": false}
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

    params = job.get("params") or {}
    with tempfile.TemporaryDirectory(prefix="probe-") as tmp:
        workdir = Path(tmp)
        extract_zip(job["zip"], workdir)
        manifest = load_manifest(find_manifest(workdir))
        agent = import_entry(workdir, manifest.entry)

        if not callable(getattr(agent, "count", None)):
            return {"supported": False}

        ctx = Context(
            params,
            task_name=manifest.name,
            max_results_per_query=manifest.limits.max_results_per_query,
        )
        try:
            value = agent.count(ctx, params)
        except Exception:
            return {"supported": True, "count": None, "error": traceback.format_exc()[-2000:]}

    if value is None:
        return {"supported": False}
    try:
        return {"supported": True, "count": int(value)}
    except (TypeError, ValueError):
        return {"supported": False}


def main(argv: list[str] | None = None) -> int:
    argv = argv or sys.argv
    if len(argv) < 3:
        print("usage: python -m collector_core.probe <job.json> <out.json>", file=sys.stderr)
        return 2

    job = json.loads(Path(argv[1]).read_text(encoding="utf-8"))
    out_path = Path(argv[2])
    try:
        result = run(job)
        code = 0
    except BaseException as exc:  # noqa: BLE001 - 把任务代码的任意异常带回父进程
        result = {"supported": False, "error": f"{exc.__class__.__name__}: {exc}"}
        code = 1
    out_path.write_text(json.dumps(result, ensure_ascii=False), encoding="utf-8")
    return code


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
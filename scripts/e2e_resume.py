"""断点续跑验证：prepare 建批次后杀死 Worker，重启 Worker 后 check 校验结果。

用法：
  python scripts/e2e_resume.py prepare --api http://127.0.0.1:8000
  # 期间杀掉 Worker，等待心跳超时后重启
  python scripts/e2e_resume.py check --api http://127.0.0.1:8000 --batch 12
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import requests

for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

TERMINAL = {"success", "partial", "failed", "cancelled"}


class Api:
    def __init__(self, base: str):
        self.base = base.rstrip("/")
        self.session = requests.Session()

    def request(self, method: str, path: str, **kwargs):
        response = self.session.request(method, f"{self.base}{path}", timeout=120, **kwargs)
        if response.status_code >= 400:
            raise RuntimeError(f"{method} {path} -> {response.status_code}: {response.text[:800]}")
        return None if not response.content else response.json()

    def get(self, path, **kwargs):
        return self.request("GET", path, **kwargs)

    def post(self, path, **kwargs):
        return self.request("POST", path, **kwargs)


def prepare(api: Api, mock: str, package_zip: Path, table: str) -> int:
    try:
        with package_zip.open("rb") as handle:
            package = api.post("/api/packages", files={"file": (package_zip.name, handle, "application/zip")})
    except RuntimeError as exc:
        if "409" not in str(exc):
            raise
        listing = api.get("/api/packages", params={"q": "demo_product_search"})
        package = next(item for item in listing["items"] if item["name"] == "demo_product_search")
        print(f"复用已有任务包 id={package['id']}")

    datasource = next(d for d in api.get("/api/datasources") if d["name"] == "本地示例库")
    task = api.post(
        "/api/tasks",
        json={
            "name": "e2e-断点续跑",
            "package_id": package["id"],
            "params": {"api_base": mock, "category": ["toys"], "page_delay": 0.3},
            "data_source_id": datasource["id"],
            "target_table": table,
            "timeout_s": 600,
        },
    )
    batch = api.post(f"/api/tasks/{task['id']}/run")
    print(f"已创建批次 {batch['id']}（任务 {task['id']}，表 {table}）")

    deadline = time.time() + 60
    while time.time() < deadline:
        detail = api.get(f"/api/batches/{batch['id']}")
        if detail["record_count"] >= 300:
            print(f"已抓取 {detail['record_count']} 条，可以杀死 Worker")
            return batch["id"]
        time.sleep(0.5)
    raise TimeoutError("等待首批数据超时")


def check(api: Api, batch_id: int, expected: int) -> int:
    deadline = time.time() + 300
    last = None
    while time.time() < deadline:
        detail = api.get(f"/api/batches/{batch_id}")
        if detail["status"] != last:
            print(f"批次状态：{detail['status']}  记录数={detail['record_count']}")
            last = detail["status"]
        if detail["status"] in TERMINAL:
            break
        time.sleep(1)
    else:
        raise TimeoutError(f"批次 {batch_id} 未在时限内结束，最后状态 {last}")

    if detail["status"] != "success":
        raise AssertionError(f"批次未成功：{detail['status']} {detail.get('error')}")

    shard = detail["shards"][0]
    preview = api.get(f"/api/batches/{batch_id}/preview", params={"limit": 5})
    if preview["total"] != expected:
        raise AssertionError(f"期望 {expected} 条，实际 {preview['total']} 条（可能有重复或遗漏）")
    if shard["attempt"] < 2:
        raise AssertionError(f"期望分片被重新领取（attempt>=2），实际 {shard['attempt']}")

    print(
        f"✓ 断点续跑成功：批次 {batch_id} 共 {preview['total']} 条，"
        f"分片尝试 {shard['attempt']} 次，断点 {shard['checkpoint']}"
    )
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["prepare", "check"])
    parser.add_argument("--api", default="http://127.0.0.1:8000")
    parser.add_argument("--mock", default="http://127.0.0.1:8899")
    parser.add_argument("--package", default="dist/demo_crawler.zip")
    parser.add_argument("--table", default="e2e_resume")
    parser.add_argument("--batch", type=int, default=0)
    parser.add_argument("--expected", type=int, default=3000)
    parser.add_argument("--state", default="dist/e2e_resume_batch.json")
    args = parser.parse_args()

    api = Api(args.api)
    if args.mode == "prepare":
        batch_id = prepare(api, args.mock, Path(args.package), args.table)
        Path(args.state).write_text(json.dumps({"batch_id": batch_id}), encoding="utf-8")
        return 0

    state = Path(args.state)
    batch_id = args.batch or (json.loads(state.read_text(encoding="utf-8"))["batch_id"] if state.exists() else 0)
    if not batch_id:
        raise SystemExit("请通过 --batch 指定批次，或先执行 prepare")
    return check(api, batch_id, args.expected)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:  # noqa: BLE001
        print(f"验证失败：{exc}", file=sys.stderr)
        raise SystemExit(1)
"""阶段 4 端到端验证：条件自动拆分。

前置：mock 站点（15000 条、单查询 offset 上限 10000）、后端、Worker 均已启动。

场景：
  A. 按总数拆分：无筛选条件 → count=15000 > 10000 → 按类目自动拆成 5 个分片。
  B. 运行时再拆分：关闭 count 探测 → 单分片抓满 10000 触发 TruncatedError →
     API 自动按类目拆出 5 个子分片，最终数据完整且无重复。
"""

from __future__ import annotations

import argparse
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
LIMIT = 10000
EXPECTED = 15000


class Api:
    def __init__(self, base: str):
        self.base = base.rstrip("/")
        self.session = requests.Session()

    def request(self, method: str, path: str, **kwargs):
        response = self.session.request(method, f"{self.base}{path}", timeout=180, **kwargs)
        if response.status_code >= 400:
            raise RuntimeError(f"{method} {path} -> {response.status_code}: {response.text[:800]}")
        return None if not response.content else response.json()

    def get(self, path, **kwargs):
        return self.request("GET", path, **kwargs)

    def post(self, path, **kwargs):
        return self.request("POST", path, **kwargs)


def ensure_package(api: Api, zip_path: Path) -> dict:
    try:
        with zip_path.open("rb") as handle:
            return api.post("/api/packages", files={"file": (zip_path.name, handle, "application/zip")})
    except RuntimeError as exc:
        if "409" not in str(exc):
            raise
    listing = api.get("/api/packages", params={"q": "demo_product_search"})
    return next(item for item in listing["items"] if item["name"] == "demo_product_search")


def wait_batch(api: Api, batch_id: int, *, timeout: float = 600.0) -> dict:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        detail = api.get(f"/api/batches/{batch_id}")
        if detail["status"] != last:
            print(
                f"  批次 {batch_id}：{detail['status']} "
                f"分片 {detail['done_shards']}/{detail['total_shards']} "
                f"失败 {detail['failed_shards']} 记录 {detail['record_count']}"
            )
            last = detail["status"]
        if detail["status"] in TERMINAL:
            return detail
        time.sleep(1)
    raise TimeoutError(f"批次 {batch_id} 超时，最后状态 {last}")


def create_and_run(api: Api, *, name: str, package_id: int, datasource_id: int, mock: str, split: dict, table: str) -> dict:
    task = api.post(
        "/api/tasks",
        json={
            "name": name,
            "package_id": package_id,
            "params": {"api_base": mock, "page_delay": 0},
            "data_source_id": datasource_id,
            "target_table": table,
            "timeout_s": 600,
            "concurrency": 2,
            "split_strategy": split,
        },
    )
    batch = api.post(f"/api/tasks/{task['id']}/run")
    print(f"  已创建批次 {batch['id']}（任务 {task['id']}）")
    return wait_batch(api, batch["id"])


def assert_total(api: Api, batch_id: int) -> None:
    preview = api.get(f"/api/batches/{batch_id}/preview", params={"limit": 3})
    if preview["total"] != EXPECTED:
        raise AssertionError(f"期望 {EXPECTED} 条，实际 {preview['total']} 条")
    print(f"  ✓ 目标库中共 {preview['total']} 条（无遗漏、无重复）")


def scenario_count(api: Api, package_id: int, datasource_id: int, mock: str) -> None:
    print("\n[A] 按总数自动拆分（count 模式）")
    detail = create_and_run(
        api,
        name="e2e-按总数拆分",
        package_id=package_id,
        datasource_id=datasource_id,
        mock=mock,
        split={"probe": True, "static": False, "dimensions": [], "max_shards": 100, "max_depth": 8},
        table="e2e_split_count",
    )
    if detail["status"] != "success":
        raise AssertionError(f"批次未成功：{detail['status']} {detail.get('error')}")

    info = detail.get("split_info") or {}
    if info.get("mode") != "count":
        raise AssertionError(f"期望 count 模式，实际 {info.get('mode')}")
    if detail["total_shards"] != 5:
        raise AssertionError(f"期望 5 个分片，实际 {detail['total_shards']}")
    for shard in detail["shards"]:
        if shard["estimated_count"] and shard["estimated_count"] > LIMIT:
            raise AssertionError(f"分片 {shard['id']} 估算 {shard['estimated_count']} 超过上限")
    print(f"  ✓ 探测 {info.get('probes')} 次，拆出 {detail['total_shards']} 个分片")
    for shard in detail["shards"]:
        print(f"    - 分片 {shard['id']}: {shard['condition'].get('category')} 估算 {shard['estimated_count']}")

    assert_total(api, detail["id"])


def scenario_runtime(api: Api, package_id: int, datasource_id: int, mock: str) -> None:
    print("\n[B] 运行时再拆分（关闭 count 探测，单分片抓满后自动切分）")
    detail = create_and_run(
        api,
        name="e2e-运行时再拆分",
        package_id=package_id,
        datasource_id=datasource_id,
        mock=mock,
        split={"probe": False, "static": False, "dimensions": [], "max_shards": 100, "max_depth": 8},
        table="e2e_split_runtime",
    )
    if detail["status"] != "success":
        raise AssertionError(f"批次未成功：{detail['status']} {detail.get('error')}")

    info = detail.get("split_info") or {}
    parents = [shard for shard in detail["shards"] if shard["status"] == "split"]
    if len(parents) != 1:
        raise AssertionError(f"期望 1 个被拆分的父分片，实际 {len(parents)}")
    children = [shard for shard in detail["shards"] if shard["parent_shard_id"] == parents[0]["id"]]
    if len(children) != 5:
        raise AssertionError(f"期望 5 个子分片，实际 {len(children)}")
    if int(info.get("dynamic_splits") or 0) != 1:
        raise AssertionError(f"期望 dynamic_splits=1，实际 {info.get('dynamic_splits')}")
    print(
        f"  ✓ 父分片 {parents[0]['id']} 抓满 {LIMIT} 条后拆分出 {len(children)} 个子分片"
        f"（{parents[0]['error_message'] or '-'}）"
    )
    assert_total(api, detail["id"])


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--api", default="http://127.0.0.1:8000")
    parser.add_argument("--mock", default="http://127.0.0.1:8899")
    parser.add_argument("--package", default="dist/demo_crawler.zip")
    args = parser.parse_args()

    api = Api(args.api)
    health = api.get("/api/health")
    print(f"后端在线：{health}")
    workers = [w for w in api.get("/api/workers") if w["online"]]
    if not workers:
        raise RuntimeError("没有在线 Worker")
    print(f"在线 Worker：{', '.join(w['id'] for w in workers)}")

    package = ensure_package(api, Path(args.package))
    datasource = next(d for d in api.get("/api/datasources") if d["name"] == "本地示例库")

    scenario_count(api, package["id"], datasource["id"], args.mock)
    scenario_runtime(api, package["id"], datasource["id"], args.mock)
    print("\n阶段 4 验证通过。")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:  # noqa: BLE001
        print(f"\n验证失败：{exc}", file=sys.stderr)
        raise SystemExit(1)
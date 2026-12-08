"""阶段 6 端到端验证：工作流（抓取 → 转换）、失败节点重跑、工作流调度。

前置：mock 站点、后端、Worker 均已启动。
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
EXPECTED = 3000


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

    def patch(self, path, **kwargs):
        return self.request("PATCH", path, **kwargs)

    def delete(self, path, **kwargs):
        return self.request("DELETE", path, **kwargs)


def ensure_package(api: Api, zip_path: Path, name: str) -> dict:
    try:
        with zip_path.open("rb") as handle:
            return api.post("/api/packages", files={"file": (zip_path.name, handle, "application/zip")})
    except RuntimeError as exc:
        if "409" not in str(exc):
            raise
    listing = api.get("/api/packages", params={"q": name})
    return next(item for item in listing["items"] if item["name"] == name)


def create_task(api: Api, *, name: str, package_id: int, datasource_id: int, params: dict, table: str) -> dict:
    return api.post(
        "/api/tasks",
        json={
            "name": name,
            "package_id": package_id,
            "params": params,
            "data_source_id": datasource_id,
            "target_table": table,
            "timeout_s": 300,
        },
    )


def create_workflow(api: Api, name: str, crawler_id: int, transform_id: int, *, force_fail: bool) -> dict:
    dag = {
        "nodes": [
            {"id": "crawl", "task_id": crawler_id, "alias": "抓取"},
            {
                "id": "clean",
                "task_id": transform_id,
                "alias": "清洗",
                "depends_on": ["crawl"],
                "params_override": {"force_fail": force_fail},
            },
        ]
    }
    return api.post("/api/workflows", json={"name": name, "dag": dag})


def wait_run(api: Api, run_id: int, *, timeout: float = 300.0) -> dict:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        detail = api.get(f"/api/workflow-runs/{run_id}")
        if detail["status"] != last:
            states = ", ".join(f"{n['id']}={n['status']}" for n in detail["nodes"])
            print(f"  运行 {run_id}：{detail['status']}（{states}）")
            last = detail["status"]
        if detail["status"] in TERMINAL:
            return detail
        time.sleep(1)
    raise TimeoutError(f"工作流运行 {run_id} 超时，最后状态 {last}")


def node_of(detail: dict, node_id: str) -> dict:
    return next(node for node in detail["nodes"] if node["id"] == node_id)


def scenario_basic(api: Api, crawler_id: int, transform_id: int) -> None:
    print("\n[A] 工作流：抓取 → 转换")
    workflow = create_workflow(api, "e2e-抓取清洗", crawler_id, transform_id, force_fail=False)
    run = api.post(f"/api/workflows/{workflow['id']}/run")
    detail = wait_run(api, run["id"])
    if detail["status"] != "success":
        raise AssertionError(f"工作流未成功：{detail['status']}")

    crawl = node_of(detail, "crawl")
    clean = node_of(detail, "clean")
    if crawl["status"] != "success" or clean["status"] != "success":
        raise AssertionError("节点状态不符合预期")

    crawl_preview = api.get(f"/api/batches/{crawl['batch_id']}/preview", params={"limit": 1})
    clean_preview = api.get(f"/api/batches/{clean['batch_id']}/preview", params={"limit": 3})
    if crawl_preview["total"] != EXPECTED:
        raise AssertionError(f"抓取批次 {crawl_preview['total']} 条，期望 {EXPECTED}")
    if clean_preview["total"] != EXPECTED:
        raise AssertionError(f"转换批次 {clean_preview['total']} 条，期望 {EXPECTED}")

    sample = clean_preview["rows"][0]
    for field in ("price_with_tax", "source_batch_id", "name"):
        if field not in sample:
            raise AssertionError(f"转换结果缺少字段 {field}：{sample}")
    if int(sample["source_batch_id"]) != int(crawl["batch_id"]):
        raise AssertionError("转换结果未记录上游批次")
    print(f"  ✓ 抓取 {crawl_preview['total']} 条 → 转换 {clean_preview['total']} 条，字段校验通过")


def scenario_retry(api: Api, crawler_id: int, transform_id: int) -> None:
    print("\n[B] 失败节点重跑")
    workflow = create_workflow(api, "e2e-失败重跑", crawler_id, transform_id, force_fail=True)
    run = api.post(f"/api/workflows/{workflow['id']}/run")
    detail = wait_run(api, run["id"])
    if detail["status"] != "failed":
        raise AssertionError(f"期望工作流失败，实际 {detail['status']}")
    clean = node_of(detail, "clean")
    if clean["status"] != "failed":
        raise AssertionError(f"期望转换节点失败，实际 {clean['status']}")
    print(f"  ✓ 转换节点按预期失败：{clean['error']}")

    # 修好配置后重跑失败节点
    patched_dag = {
        "nodes": [
            {"id": "crawl", "task_id": crawler_id, "alias": "抓取"},
            {
                "id": "clean",
                "task_id": transform_id,
                "alias": "清洗",
                "depends_on": ["crawl"],
                "params_override": {"force_fail": False},
            },
        ]
    }
    api.patch(f"/api/workflows/{workflow['id']}", json={"dag": patched_dag})
    retried = api.post(f"/api/workflow-runs/{run['id']}/retry-failed")
    detail = wait_run(api, retried["id"])
    if detail["status"] != "success":
        raise AssertionError(f"重跑后仍未成功：{detail['status']}")

    clean = node_of(detail, "clean")
    if clean["attempts"] < 2:
        raise AssertionError(f"期望转换节点尝试 >= 2 次，实际 {clean['attempts']}")
    preview = api.get(f"/api/batches/{clean['batch_id']}/preview", params={"limit": 1})
    if preview["total"] != EXPECTED:
        raise AssertionError(f"重跑后转换结果 {preview['total']} 条，期望 {EXPECTED}")
    print(f"  ✓ 重跑后成功，转换节点尝试 {clean['attempts']} 次，{preview['total']} 条")


def scenario_schedule(api: Api, workflow_id: int) -> None:
    print("\n[C] 工作流定时调度")
    schedule = api.post(
        "/api/schedules",
        json={"workflow_id": workflow_id, "kind": "interval", "expr": "5", "skip_if_running": True},
    )

    deadline = time.time() + 60
    triggered = None
    while time.time() < deadline:
        runs = api.get(f"/api/workflows/{workflow_id}/runs", params={"limit": 10})
        for item in runs:
            if item["trigger_kind"] == "schedule":
                triggered = item
                break
        if triggered:
            break
        time.sleep(1)
    api.delete(f"/api/schedules/{schedule['id']}")
    if triggered is None:
        raise TimeoutError("工作流调度未在 60s 内触发运行")
    print(f"  ✓ 调度触发了工作流运行 #{triggered['id']}（status={triggered['status']}）")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--api", default="http://127.0.0.1:8000")
    parser.add_argument("--mock", default="http://127.0.0.1:8899")
    parser.add_argument("--crawler-package", default="dist/demo_crawler.zip")
    parser.add_argument("--transform-package", default="dist/demo_transform.zip")
    args = parser.parse_args()

    api = Api(args.api)
    print(f"后端在线：{api.get('/api/health')}")
    workers = [w for w in api.get("/api/workers") if w["online"]]
    if not workers:
        raise RuntimeError("没有在线 Worker")
    print(f"在线 Worker：{', '.join(w['id'] for w in workers)}")

    crawler_pkg = ensure_package(api, Path(args.crawler_package), "demo_product_search")
    transform_pkg = ensure_package(api, Path(args.transform_package), "demo_clean_products")
    datasource = next(d for d in api.get("/api/datasources") if d["name"] == "本地示例库")

    crawler = create_task(
        api,
        name="e2e-工作流抓取",
        package_id=crawler_pkg["id"],
        datasource_id=datasource["id"],
        params={"api_base": args.mock, "category": ["electronics"], "page_delay": 0},
        table="e2e_wf_crawl",
    )
    transform = create_task(
        api,
        name="e2e-工作流清洗",
        package_id=transform_pkg["id"],
        datasource_id=datasource["id"],
        params={},
        table="e2e_wf_clean",
    )

    scenario_basic(api, crawler["id"], transform["id"])

    workflow = create_workflow(api, "e2e-工作流调度", crawler["id"], transform["id"], force_fail=False)
    scenario_schedule(api, workflow["id"])

    scenario_retry(api, crawler["id"], transform["id"])
    print("\n阶段 6 验证通过。")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:  # noqa: BLE001
        print(f"\n验证失败：{exc}", file=sys.stderr)
        raise SystemExit(1)
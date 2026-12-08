"""生产化联调：PostgreSQL 元数据 + S3 对象存储 + 多目标库（PG / ClickHouse / MongoDB）。

前置：
  - 可选组件需一并启动：
      docker compose -f deploy/docker-compose.yml --profile mongo --profile clickhouse up -d
    （导出走后端当前存储；要验证 S3 再加 --profile s3 并设置 COLLECTOR_STORAGE_BACKEND=s3）
  - 后端使用生产环境变量启动（PG + S3 + 令牌 + 告警 Webhook）
  - Worker 使用同一个令牌启动
  - mock 站点 8899
"""

from __future__ import annotations

import argparse
import json
import os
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
RESULTS: list[tuple[str, str]] = []


class Api:
    def __init__(self, base: str, token: str):
        self.base = base.rstrip("/")
        self.token = token
        self.session = requests.Session()
        from requests.adapters import HTTPAdapter
        from urllib3.util.retry import Retry

        retry = Retry(total=4, backoff_factor=1.0, allowed_methods=frozenset({"GET", "POST"}),
                      status_forcelist=(502, 503, 504))
        self.session.mount("http://", HTTPAdapter(max_retries=retry))
        self.session.mount("https://", HTTPAdapter(max_retries=retry))
        if token:
            self.session.headers["X-API-Token"] = token

    def request(self, method: str, path: str, **kwargs):
        response = self.session.request(method, f"{self.base}{path}", timeout=180, **kwargs)
        if response.status_code >= 400:
            raise RuntimeError(f"{method} {path} -> {response.status_code}: {response.text[:600]}")
        return None if not response.content else response.json()

    def get(self, path, **kwargs):
        return self.request("GET", path, **kwargs)

    def post(self, path, **kwargs):
        return self.request("POST", path, **kwargs)


def check(name: str, ok: bool, detail: str = "") -> None:
    mark = "✓" if ok else "✗"
    print(f"{mark} {name}" + (f"（{detail}）" if detail else ""))
    RESULTS.append((name, "PASS" if ok else f"FAIL: {detail}"))
    if not ok:
        raise AssertionError(f"{name}：{detail}")


def ensure_package(api: Api, zip_path: Path, name: str) -> dict:
    try:
        with zip_path.open("rb") as handle:
            return api.post("/api/packages", files={"file": (zip_path.name, handle, "application/zip")})
    except RuntimeError as exc:
        if "409" not in str(exc):
            raise
    listing = api.get("/api/packages", params={"q": name})
    return next(item for item in listing["items"] if item["name"] == name)


def ensure_datasource(api: Api, payload: dict) -> dict:
    existing = {item["name"]: item for item in api.get("/api/datasources")}
    if payload["name"] in existing:
        return existing[payload["name"]]
    return api.post("/api/datasources", json=payload)


def wait_batch(api: Api, batch_id: int, *, timeout: float = 300.0) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        detail = api.get(f"/api/batches/{batch_id}")
        if detail["status"] in TERMINAL:
            return detail
        time.sleep(1)
    raise TimeoutError(f"批次 {batch_id} 超时")


def create_task(api: Api, *, name, package_id, datasource_id, params, table, **extra) -> dict:
    payload = {
        "name": name,
        "package_id": package_id,
        "params": params,
        "data_source_id": datasource_id,
        "target_table": table,
        "timeout_s": 300,
    }
    payload.update(extra)
    return api.post("/api/tasks", json=payload)


def run_task(api: Api, task: dict, *, timeout: float = 300.0) -> dict:
    batch = api.post(f"/api/tasks/{task['id']}/run")
    return wait_batch(api, batch["id"], timeout=timeout)


def check_preview(api: Api, batch: dict, expected: int, label: str) -> dict:
    preview = api.get(f"/api/batches/{batch['id']}/preview", params={"limit": 3})
    check(f"{label} 写入 {expected} 条", preview["total"] == expected, f"实际 {preview['total']}")
    return preview


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--api", default="http://127.0.0.1:8000")
    parser.add_argument("--token", default=os.environ.get("COLLECTOR_AUTH_TOKEN", "dev-token-change-me"))
    parser.add_argument("--mock", default="http://host.docker.internal:8899")
    parser.add_argument("--pg-host", default="postgres")
    parser.add_argument("--ch-host", default="clickhouse")
    parser.add_argument("--mongo-host", default="mongo")
    parser.add_argument("--ds-prefix", default="联调")
    parser.add_argument("--crawler", default="dist/demo_crawler.zip")
    parser.add_argument("--transform", default="dist/demo_transform.zip")
    args = parser.parse_args()

    api = Api(args.api, args.token)
    health = api.get("/api/health")
    print(f"后端：{health['name']} v{health['version']}  存储={health['storage']}")

    # ---------------- 鉴权 ----------------
    anonymous = requests.get(f"{args.api}/api/tasks", timeout=10)
    check("无令牌访问被拒绝", anonymous.status_code == 401, f"HTTP {anonymous.status_code}")
    wrong = requests.get(f"{args.api}/api/tasks", headers={"X-API-Token": "wrong"}, timeout=10)
    check("错误令牌被拒绝", wrong.status_code == 401, f"HTTP {wrong.status_code}")

    workers = [w for w in api.get("/api/workers") if w["online"]]
    check("Worker 在线（令牌鉴权）", bool(workers), ", ".join(w["id"] for w in workers))

    # ---------------- 依赖库 ----------------
    postgres_ds = ensure_datasource(
        api,
        {
            "name": f"{args.ds_prefix}-PostgreSQL",
            "kind": "postgresql",
            "conn": {
                "host": args.pg_host,
                "port": 5432,
                "database": "collector",
                "username": "collector",
            },
            "password": "collector",
        },
    )
    clickhouse_ds = ensure_datasource(
        api,
        {
            "name": f"{args.ds_prefix}-ClickHouse",
            "kind": "clickhouse",
            "conn": {"host": args.ch_host, "port": 8123, "database": "default", "username": "default"},
        },
    )
    mongo_ds = ensure_datasource(
        api,
        {
            "name": f"{args.ds_prefix}-MongoDB",
            "kind": "mongodb",
            "conn": {"host": args.mongo_host, "port": 27017, "database": "collector"},
        },
    )
    check("数据源创建/连通", all([postgres_ds, clickhouse_ds, mongo_ds]),
          f"{postgres_ds['kind']}/{clickhouse_ds['kind']}/{mongo_ds['kind']}")

    package = ensure_package(api, Path(args.crawler), "demo_product_search")
    transform_package = ensure_package(api, Path(args.transform), "demo_clean_products")

    base_params = {"api_base": args.mock, "category": ["electronics"], "page_delay": 0}

    # ---------------- PostgreSQL 目标 ----------------
    pg_task = create_task(
        api,
        name="生产PG-抓取",
        package_id=package["id"],
        datasource_id=postgres_ds["id"],
        params=base_params,
        table="prod_pg_items",
    )
    pg_batch = run_task(api, pg_task)
    check("PostgreSQL 批次成功", pg_batch["status"] == "success", pg_batch["status"])
    check_preview(api, pg_batch, 3000, "PostgreSQL")

    # ---------------- ClickHouse 目标 ----------------
    ch_task = create_task(
        api,
        name="生产CH-抓取",
        package_id=package["id"],
        datasource_id=clickhouse_ds["id"],
        params=base_params,
        table="prod_ch_items",
    )
    ch_batch = run_task(api, ch_task)
    check("ClickHouse 批次成功", ch_batch["status"] == "success", ch_batch["status"])
    ch_preview = check_preview(api, ch_batch, 3000, "ClickHouse")
    check("ClickHouse 字段完整", "price_with_tax" in ch_preview["columns"] or "price" in ch_preview["columns"],
          ",".join(ch_preview["columns"][:8]))

    # ---------------- MongoDB 目标 ----------------
    mongo_task = create_task(
        api,
        name="生产Mongo-抓取",
        package_id=package["id"],
        datasource_id=mongo_ds["id"],
        params=base_params,
        table="prod_mongo_items",
    )
    mongo_batch = run_task(api, mongo_task)
    check("MongoDB 批次成功", mongo_batch["status"] == "success", mongo_batch["status"])
    check_preview(api, mongo_batch, 3000, "MongoDB")

    # ---------------- 导出（PostgreSQL 批次） ----------------
    for fmt in ("csv", "parquet"):
        exported = api.post("/api/exports", json={"format": fmt, "batch_id": pg_batch["id"]})
        download = api.session.get(f"{args.api}{exported['download_url']}", timeout=60)
        check(f"导出 {fmt.upper()} 3000 行", download.status_code == 200 and exported["rows"] == 3000,
              f"rows={exported['rows']} bytes={len(download.content)}")

    # ---------------- 工作流（PG → 清洗 → PG） ----------------
    wf_crawl = create_task(
        api,
        name="生产工作流-抓取",
        package_id=package["id"],
        datasource_id=postgres_ds["id"],
        params=base_params,
        table="prod_wf_crawl",
    )
    wf_clean = create_task(
        api,
        name="生产工作流-清洗",
        package_id=transform_package["id"],
        datasource_id=postgres_ds["id"],
        params={},
        table="prod_wf_clean",
    )
    workflow = api.post(
        "/api/workflows",
        json={
            "name": "生产工作流-抓取清洗",
            "dag": {
                "nodes": [
                    {"id": "crawl", "task_id": wf_crawl["id"], "alias": "抓取"},
                    {"id": "clean", "task_id": wf_clean["id"], "alias": "清洗", "depends_on": ["crawl"]},
                ]
            },
        },
    )
    run = api.post(f"/api/workflows/{workflow['id']}/run")
    deadline = time.time() + 300
    detail = None
    while time.time() < deadline:
        detail = api.get(f"/api/workflow-runs/{run['id']}")
        if detail["status"] in TERMINAL:
            break
        time.sleep(1)
    nodes = {node["id"]: node for node in detail["nodes"]}
    check("工作流（PostgreSQL）成功", detail["status"] == "success",
          f"{detail['status']} crawl={nodes['crawl']['status']} clean={nodes['clean']['status']}")
    clean_preview = api.get(f"/api/batches/{nodes['clean']['batch_id']}/preview", params={"limit": 2})
    sample = (clean_preview["rows"] or [{}])[0]
    check(
        "转换输入来自上游 PG 批次",
        clean_preview["total"] == 3000 and int(sample.get("source_batch_id") or -1) == nodes["crawl"]["batch_id"],
        f"rows={clean_preview['total']} source={sample.get('source_batch_id')}",
    )

    # ---------------- 告警 Webhook ----------------
    fail_task = create_task(
        api,
        name="生产-失败告警",
        package_id=package["id"],
        datasource_id=postgres_ds["id"],
        params={"api_base": "http://127.0.0.1:1", "category": ["books"], "page_delay": 0},
        table="prod_fail",
        timeout_s=60,
        retry_policy={"max_attempts": 1, "backoff": "fixed", "base_s": 1, "max_s": 5},
        split_strategy={"probe": False, "static": False, "dimensions": []},
    )
    failed_batch = run_task(api, fail_task, timeout=180)
    notification = None
    deadline = time.time() + 60
    while time.time() < deadline:
        items = api.get("/api/notifications", params={"limit": 50})
        notification = next(
            (item for item in items if item["batch_id"] == failed_batch["id"] and item["kind"] == "batch_failed"),
            None,
        )
        if notification:
            break
        time.sleep(1)
    check(
        "失败告警已投递 Webhook",
        failed_batch["status"] == "failed" and notification is not None and notification["delivered"],
        f"status={failed_batch['status']} delivered={notification and notification['delivered']}",
    )

    # ---------------- 指标 ----------------
    metrics = api.session.get(f"{args.api}/metrics", timeout=15).text
    check("Prometheus 指标", "collector_batches" in metrics and "collector_records_total" in metrics)

    print("\n========== 生产化联调结果 ==========")
    for name, status in RESULTS:
        print(f"  [{status}] {name}")
    passed = sum(1 for _, status in RESULTS if status == "PASS")
    print(f"\n{passed}/{len(RESULTS)} 项通过")
    return 0 if passed == len(RESULTS) else 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:  # noqa: BLE001
        print(f"\n联调中断：{exc}", file=sys.stderr)
        for name, status in RESULTS:
            print(f"  [{status}] {name}", file=sys.stderr)
        raise SystemExit(1)
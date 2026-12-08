"""整体验收（阶段 1–7 全链路）。

前置：mock 站点（8899 主站 / 8898 限流站）、后端（8000）、Worker 已启动。

场景（按阶段）：
  2. 基础抓取入库（3000 条）+ 试运行预览
  3. 429 限流自动重试、断点续跑（超时中断 → 续跑成功无重复）
  4. 条件自动拆分：count 模式 15000 条拆 5 片；运行时再拆分
  5. interval 调度自动触发；SSE 进度事件；CSV 导出
  6. 工作流：抓取 → 转换（input 传递）；工作流调度触发
  7. 批次失败告警落库；/metrics 指标
"""

from __future__ import annotations

import argparse
import json
import sys
import threading
import time
from pathlib import Path

import requests

for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

TERMINAL = {"success", "partial", "failed", "cancelled"}
RESULT: list[tuple[str, str]] = []


class Api:
    def __init__(self, base: str):
        self.base = base.rstrip("/")
        self.session = requests.Session()

    def request(self, method: str, path: str, **kwargs):
        response = self.session.request(method, f"{self.base}{path}", timeout=180, **kwargs)
        if response.status_code >= 400:
            raise RuntimeError(f"{method} {path} -> {response.status_code}: {response.text[:600]}")
        return None if not response.content else response.json()

    def get(self, path, **kwargs):
        return self.request("GET", path, **kwargs)

    def post(self, path, **kwargs):
        return self.request("POST", path, **kwargs)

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


def wait_batch(api: Api, batch_id: int, *, timeout: float = 300.0) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        detail = api.get(f"/api/batches/{batch_id}")
        if detail["status"] in TERMINAL:
            return detail
        time.sleep(1)
    raise TimeoutError(f"批次 {batch_id} 超时")


def wait_run(api: Api, run_id: int, *, timeout: float = 300.0) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        detail = api.get(f"/api/workflow-runs/{run_id}")
        if detail["status"] in TERMINAL:
            return detail
        time.sleep(1)
    raise TimeoutError(f"工作流运行 {run_id} 超时")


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


def check(name: str, ok: bool, detail: str = "") -> None:
    mark = "✓" if ok else "✗"
    line = f"{mark} {name}" + (f"（{detail}）" if detail else "")
    print(line)
    RESULT.append((name, "PASS" if ok else f"FAIL: {detail}"))
    if not ok:
        raise AssertionError(line)


def collect_events(api: Api, batch_id: int, seconds: float) -> list[dict]:
    events = []
    with api.session.get(f"{api.base}/api/batches/{batch_id}/events", stream=True, timeout=seconds + 30) as response:
        start = time.time()
        buffer = ""
        for chunk in response.iter_content(chunk_size=None, decode_unicode=True):
            buffer += chunk
            while "\n\n" in buffer:
                block, buffer = buffer.split("\n\n", 1)
                for line in block.splitlines():
                    if line.startswith("data: "):
                        try:
                            events.append(json.loads(line[len("data: "):]))
                        except json.JSONDecodeError:
                            pass
            if time.time() - start > seconds:
                break
    return events


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--api", default="http://127.0.0.1:8000")
    parser.add_argument("--mock", default="http://127.0.0.1:8899")
    parser.add_argument("--mock-429", default="http://127.0.0.1:8898")
    parser.add_argument("--crawler", default="dist/demo_crawler.zip")
    parser.add_argument("--transform", default="dist/demo_transform.zip")
    args = parser.parse_args()

    api = Api(args.api)
    health = api.get("/api/health")
    print(f"后端：{health['name']} v{health['version']}")
    workers = [w for w in api.get("/api/workers") if w["online"]]
    check("Worker 在线", bool(workers), ", ".join(w["id"] for w in workers))

    crawler_pkg = ensure_package(api, Path(args.crawler), "demo_product_search")
    transform_pkg = ensure_package(api, Path(args.transform), "demo_clean_products")
    datasource = next(d for d in api.get("/api/datasources") if d["name"] == "本地示例库")
    categories = [
        "electronics",
        "books",
        "apparel",
        "food",
        "toys",
    ]

    # ---------------- 阶段 2：基础链路 ----------------
    print("\n—— 阶段 2：任务包 → 任务 → 批次 → 入库 ——")
    task = create_task(
        api,
        name="验收-基础抓取",
        package_id=crawler_pkg["id"],
        datasource_id=datasource["id"],
        params={"api_base": args.mock, "category": [categories[0]], "page_delay": 0},
        table="acc_basic",
    )
    batch = api.post(f"/api/tasks/{task['id']}/run")
    detail = wait_batch(api, batch["id"])
    check("批次成功", detail["status"] == "success", detail["status"])
    preview = api.get(f"/api/batches/{batch['id']}/preview", params={"limit": 1})
    check("数据落库 3000 条", preview["total"] == 3000, str(preview["total"]))
    trial = api.post(f"/api/tasks/{task['id']}/preview", json={"limit": 2})
    check("试运行预览", len(trial["records"]) == 2 and trial["schema_def"]["primary_key"] == ["item_id"])

    # ---------------- 阶段 3：重试 + 断点 ----------------
    print("\n—— 阶段 3：限流重试 / 断点续跑 ——")
    try:
        requests.post(f"{args.mock_429}/chaos?times=8", timeout=5)
    except Exception:  # noqa: BLE001 - mock 没有 chaos 接口时忽略
        pass
    retry_task = create_task(
        api,
        name="验收-限流重试",
        package_id=crawler_pkg["id"],
        datasource_id=datasource["id"],
        params={"api_base": args.mock_429, "category": [categories[1]], "page_delay": 0},
        table="acc_retry",
        retry_policy={"max_attempts": 8, "backoff": "fixed", "base_s": 2, "max_s": 10},
        split_strategy={"probe": False, "static": False, "dimensions": [], "max_shards": 20},
    )
    batch = api.post(f"/api/tasks/{retry_task['id']}/run")
    detail = wait_batch(api, batch["id"])
    shard = detail["shards"][0]
    check("限流后自动重试成功", detail["status"] == "success" and shard["attempt"] >= 2,
          f"status={detail['status']} attempt={shard['attempt']}")
    preview = api.get(f"/api/batches/{batch['id']}/preview", params={"limit": 1})
    check("重试批次无重复", preview["total"] == 3000, str(preview["total"]))

    resume_task = create_task(
        api,
        name="验收-断点续跑",
        package_id=crawler_pkg["id"],
        datasource_id=datasource["id"],
        params={"api_base": args.mock, "category": [categories[2]], "page_delay": 0.7},
        table="acc_resume",
        timeout_s=10,
        retry_policy={"max_attempts": 10, "backoff": "fixed", "base_s": 1, "max_s": 5},
    )
    batch = api.post(f"/api/tasks/{resume_task['id']}/run")
    detail = wait_batch(api, batch["id"], timeout=420)
    shard = detail["shards"][0]
    check("超时中断后续跑成功", detail["status"] == "success" and shard["attempt"] >= 2,
          f"status={detail['status']} attempt={shard['attempt']} checkpoint={shard['checkpoint']}")
    preview = api.get(f"/api/batches/{batch['id']}/preview", params={"limit": 1})
    check("续跑无重复", preview["total"] == 3000, str(preview["total"]))

    # ---------------- 阶段 4：拆分 ----------------
    print("\n—— 阶段 4：条件自动拆分 ——")
    split_task = create_task(
        api,
        name="验收-按总数拆分",
        package_id=crawler_pkg["id"],
        datasource_id=datasource["id"],
        params={"api_base": args.mock, "page_delay": 0},
        table="acc_split",
        split_strategy={"probe": True, "static": False, "dimensions": [], "max_shards": 50},
        concurrency=2,
    )
    batch = api.post(f"/api/tasks/{split_task['id']}/run")
    detail = wait_batch(api, batch["id"], timeout=420)
    info = detail.get("split_info") or {}
    check("count 拆分 5 片", detail["status"] == "success" and detail["total_shards"] == 5 and info.get("mode") == "count",
          f"shards={detail['total_shards']} mode={info.get('mode')}")
    preview = api.get(f"/api/batches/{batch['id']}/preview", params={"limit": 1})
    check("拆分后 15000 条无重复", preview["total"] == 15000, str(preview["total"]))

    runtime_task = create_task(
        api,
        name="验收-运行时拆分",
        package_id=crawler_pkg["id"],
        datasource_id=datasource["id"],
        params={"api_base": args.mock, "page_delay": 0},
        table="acc_split_rt",
        split_strategy={"probe": False, "static": False, "dimensions": [], "max_shards": 50},
        concurrency=2,
    )
    batch = api.post(f"/api/tasks/{runtime_task['id']}/run")
    detail = wait_batch(api, batch["id"], timeout=480)
    info = detail.get("split_info") or {}
    parents = [s for s in detail["shards"] if s["status"] == "split"]
    check("运行时再拆分", detail["status"] == "success" and len(parents) == 1 and info.get("dynamic_splits") == 1,
          f"parents={len(parents)} dynamic={info.get('dynamic_splits')}")
    preview = api.get(f"/api/batches/{batch['id']}/preview", params={"limit": 1})
    check("运行时拆分 15000 条无重复", preview["total"] == 15000, str(preview["total"]))

    # ---------------- 阶段 5：调度 / SSE / 导出 ----------------
    print("\n—— 阶段 5：调度 / 实时进度 / 导出 ——")
    sched_task = create_task(
        api,
        name="验收-调度触发",
        package_id=crawler_pkg["id"],
        datasource_id=datasource["id"],
        params={"api_base": args.mock, "category": [categories[3]], "page_delay": 0},
        table="acc_sched",
    )
    schedule = api.post("/api/schedules", json={"task_id": sched_task["id"], "kind": "interval", "expr": "5"})
    deadline = time.time() + 60
    sched_batch = None
    while time.time() < deadline:
        batches = api.get(f"/api/tasks/{sched_task['id']}/batches", params={"limit": 3})
        if batches["total"] >= 1:
            sched_batch = batches["items"][0]
            break
        time.sleep(1)
    api.delete(f"/api/schedules/{schedule['id']}")
    check("interval 调度触发批次", sched_batch is not None and sched_batch["trigger_kind"] == "schedule",
          f"batch={sched_batch and sched_batch['id']}")

    events_task = create_task(
        api,
        name="验收-实时进度",
        package_id=crawler_pkg["id"],
        datasource_id=datasource["id"],
        params={"api_base": args.mock, "category": [categories[4]], "page_delay": 0.05},
        table="acc_events",
    )
    batch = api.post(f"/api/tasks/{events_task['id']}/run")
    events = []
    thread = threading.Thread(target=lambda: events.extend(collect_events(api, batch["id"], seconds=25)))
    thread.start()
    detail = wait_batch(api, batch["id"])
    thread.join()
    kinds = {e.get("type") for e in events}
    check("SSE 进度事件", detail["status"] == "success" and "progress" in kinds and "batch" in kinds,
          f"{len(events)} 个事件 {sorted(kinds)}")

    exported = api.post("/api/exports", json={"format": "csv", "batch_id": batch["id"]})
    download = api.session.get(f"{api.base}{exported['download_url']}", timeout=60)
    lines = [l for l in download.text.splitlines() if l.strip()]
    check("CSV 导出 3000 行", download.status_code == 200 and exported["rows"] == 3000 and len(lines) == 3001,
          f"rows={exported['rows']} bytes={len(download.content)}")

    # ---------------- 阶段 6：工作流 ----------------
    print("\n—— 阶段 6：工作流（抓取 → 转换）——")
    wf_task_crawl = create_task(
        api,
        name="验收-工作流抓取",
        package_id=crawler_pkg["id"],
        datasource_id=datasource["id"],
        params={"api_base": args.mock, "category": [categories[0]], "page_delay": 0},
        table="acc_wf_crawl",
    )
    wf_task_clean = create_task(
        api,
        name="验收-工作流清洗",
        package_id=transform_pkg["id"],
        datasource_id=datasource["id"],
        params={},
        table="acc_wf_clean",
    )
    dag = {
        "nodes": [
            {"id": "crawl", "task_id": wf_task_crawl["id"], "alias": "抓取"},
            {"id": "clean", "task_id": wf_task_clean["id"], "alias": "清洗", "depends_on": ["crawl"]},
        ]
    }
    workflow = api.post("/api/workflows", json={"name": "验收-抓取清洗", "dag": dag})
    run = api.post(f"/api/workflows/{workflow['id']}/run")
    detail = wait_run(api, run["id"])
    crawl = next(n for n in detail["nodes"] if n["id"] == "crawl")
    clean = next(n for n in detail["nodes"] if n["id"] == "clean")
    check("工作流全部成功", detail["status"] == "success" and crawl["status"] == "success" and clean["status"] == "success")

    clean_preview = api.get(f"/api/batches/{clean['batch_id']}/preview", params={"limit": 2})
    sample = (clean_preview["rows"] or [{}])[0]
    check("转换输入来自上游批次", clean_preview["total"] == 3000 and int(sample.get("source_batch_id") or -1) == crawl["batch_id"],
          f"rows={clean_preview['total']} source_batch={sample.get('source_batch_id')}")

    schedule = api.post("/api/schedules", json={"workflow_id": workflow["id"], "kind": "interval", "expr": "5"})
    deadline = time.time() + 60
    wf_triggered = False
    while time.time() < deadline:
        runs = api.get(f"/api/workflows/{workflow['id']}/runs", params={"limit": 10})
        if any(item["trigger_kind"] == "schedule" for item in runs):
            wf_triggered = True
            break
        time.sleep(1)
    api.delete(f"/api/schedules/{schedule['id']}")
    check("工作流调度触发", wf_triggered)

    # ---------------- 阶段 7：告警 / 指标 / 鉴权 ----------------
    print("\n—— 阶段 7：告警 / 指标 ——")
    fail_task = create_task(
        api,
        name="验收-失败告警",
        package_id=crawler_pkg["id"],
        datasource_id=datasource["id"],
        params={"api_base": "http://127.0.0.1:1", "category": [categories[1]], "page_delay": 0},
        table="acc_fail",
        retry_policy={"max_attempts": 1, "backoff": "fixed", "base_s": 1, "max_s": 5},
        timeout_s=60,
    )
    batch = api.post(f"/api/tasks/{fail_task['id']}/run")
    detail = wait_batch(api, batch["id"], timeout=180)
    notifications = api.get("/api/notifications", params={"limit": 50})
    hit = next((n for n in notifications if n["batch_id"] == batch["id"] and n["kind"] == "batch_failed"), None)
    check("批次失败产生告警", detail["status"] == "failed" and hit is not None and hit["level"] == "error",
          f"batch={batch['id']} status={detail['status']}")

    metrics = api.session.get(f"{api.base}/metrics", timeout=15).text
    check("Prometheus 指标", "collector_batches" in metrics and "collector_records_total" in metrics)

    print("\n========== 验收结果 ==========")
    passed = sum(1 for _, status in RESULT if status == "PASS")
    for name, status in RESULT:
        print(f"  [{status}] {name}")
    print(f"\n{passed}/{len(RESULT)} 项通过")
    return 0 if passed == len(RESULT) else 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:  # noqa: BLE001
        print(f"\n验收中断：{exc}", file=sys.stderr)
        for name, status in RESULT:
            print(f"  [{status}] {name}", file=sys.stderr)
        raise SystemExit(1)
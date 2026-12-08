"""端到端冒烟验证（阶段 2 / 3 的核心链路）。

前置：
  1. mock 站点运行在 --mock（示例 8899）
  2. 后端运行在 --api（示例 http://127.0.0.1:8000）
  3. 至少一个 Worker 已连接

覆盖：
  - 上传任务包 → 创建任务 → 手动触发批次
  - Worker 领取分片 → 抓取 → 自动建表写入 SQLite → 批次成功
  - 429 限流 → RetryableError → 自动退避重试后成功
  - 暂停（保留断点）→ 恢复 → 继续抓完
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


def upload_package(api: Api, zip_path: Path) -> dict:
    with zip_path.open("rb") as handle:
        try:
            return api.post("/api/packages", files={"file": (zip_path.name, handle, "application/zip")})
        except RuntimeError as exc:
            if "409" not in str(exc):
                raise
    listing = api.get("/api/packages", params={"q": "demo_product_search"})
    for item in listing["items"]:
        if item["name"] == "demo_product_search":
            print(f"  任务包已存在，复用 id={item['id']} v{item['version']}")
            return item
    raise RuntimeError("任务包上传失败且找不到已有版本")


def find_datasource(api: Api, name: str) -> dict:
    for item in api.get("/api/datasources"):
        if item["name"] == name:
            return item
    raise RuntimeError(f"未找到数据源 {name}，请确认后端已初始化示例数据源")


def create_task(api: Api, *, name: str, package_id: int, datasource_id: int, params: dict, table: str, retry=None) -> dict:
    payload = {
        "name": name,
        "package_id": package_id,
        "params": params,
        "data_source_id": datasource_id,
        "target_table": table,
        "write_mode": "upsert",
        "timeout_s": 600,
        "concurrency": 1,
    }
    if retry:
        payload["retry_policy"] = retry
    return api.post("/api/tasks", json=payload)


def wait_batch(api: Api, batch_id: int, *, timeout: float = 240.0, until: set[str] | None = None, extra=None):
    until = until or TERMINAL
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        detail = api.get(f"/api/batches/{batch_id}")
        if detail["status"] != last:
            print(f"  批次 {batch_id} 状态：{detail['status']}  记录数={detail['record_count']}")
            last = detail["status"]
        if detail["status"] in until and (extra is None or extra(detail)):
            return detail
        time.sleep(1)
    raise TimeoutError(f"批次 {batch_id} 等待超时，最后状态：{last}")


def assert_rows(api: Api, batch_id: int, expected: int, label: str) -> None:
    preview = api.get(f"/api/batches/{batch_id}/preview", params={"limit": 5})
    if preview["total"] != expected:
        raise AssertionError(f"{label}：期望 {expected} 条，实际 {preview['total']} 条")
    print(f"  ✓ {label}：{preview['total']} 条，样例字段 {preview['columns'][:6]}")


def scenario_basic(api: Api, mock: str, package_id: int, datasource_id: int) -> int:
    print("\n[1] 基础链路：类目 electronics（3000 条）")
    task = create_task(
        api,
        name="e2e-基础抓取",
        package_id=package_id,
        datasource_id=datasource_id,
        params={"api_base": mock, "category": ["electronics"], "page_delay": 0.005},
        table="e2e_basic",
    )
    batch = api.post(f"/api/tasks/{task['id']}/run")
    detail = wait_batch(api, batch["id"])
    assert detail["status"] == "success", detail
    assert_rows(api, batch["id"], 3000, "基础批次")
    return batch["id"]


def scenario_retry(api: Api, mock_429: str, package_id: int, datasource_id: int) -> int:
    print("\n[2] 自动重试：mock 前 2 个请求返回 429")
    task = create_task(
        api,
        name="e2e-限流重试",
        package_id=package_id,
        datasource_id=datasource_id,
        params={"api_base": mock_429, "category": ["books"], "page_delay": 0},
        table="e2e_retry",
        retry={"max_attempts": 8, "backoff": "fixed", "base_s": 2, "max_s": 10},
    )
    batch = api.post(f"/api/tasks/{task['id']}/run")
    detail = wait_batch(api, batch["id"])
    assert detail["status"] == "success", detail
    shard = detail["shards"][0]
    if shard["attempt"] < 2:
        raise AssertionError(f"期望发生重试（attempt>=2），实际 attempt={shard['attempt']}")
    print(f"  ✓ 经历 {shard['attempt']} 次尝试后成功")
    assert_rows(api, batch["id"], 3000, "重试批次")
    return batch["id"]


def scenario_pause(api: Api, mock: str, package_id: int, datasource_id: int) -> int:
    print("\n[3] 暂停 / 恢复：保留断点")
    task = create_task(
        api,
        name="e2e-暂停恢复",
        package_id=package_id,
        datasource_id=datasource_id,
        params={"api_base": mock, "category": ["apparel"], "page_delay": 0.25},
        table="e2e_pause",
    )
    batch = api.post(f"/api/tasks/{task['id']}/run")

    deadline = time.time() + 60
    while time.time() < deadline:
        detail = api.get(f"/api/batches/{batch['id']}")
        if detail["record_count"] > 0:
            break
        time.sleep(0.5)
    else:
        raise TimeoutError("等待首批数据超时")

    print(f"  抓取到 {detail['record_count']} 条后暂停")
    api.post(f"/api/batches/{batch['id']}/pause")

    def paused_and_idle(d):
        return d["status"] == "paused" and all(s["status"] != "running" for s in d["shards"])

    detail = wait_batch(api, batch["id"], timeout=90, until={"paused"}, extra=paused_and_idle)
    shard = detail["shards"][0]
    checkpoint = shard["checkpoint"]
    if not checkpoint.get("page"):
        raise AssertionError(f"暂停后未保留断点：{checkpoint}")
    print(f"  ✓ 已暂停，断点 page={checkpoint['page']}，已抓 {shard['record_count']} 条")

    api.post(f"/api/batches/{batch['id']}/resume")
    detail = wait_batch(api, batch["id"], timeout=240)
    assert detail["status"] == "success", detail
    print(f"  ✓ 恢复后完成，最终 {detail['record_count']} 条")
    assert_rows(api, batch["id"], 3000, "暂停恢复批次")
    return batch["id"]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--api", default="http://127.0.0.1:8000")
    parser.add_argument("--mock", default="http://127.0.0.1:8899")
    parser.add_argument("--mock-429", default="http://127.0.0.1:8898")
    parser.add_argument("--package", default="dist/demo_crawler.zip")
    args = parser.parse_args()

    api = Api(args.api)
    health = api.get("/api/health")
    print(f"后端在线：{health}")
    workers = api.get("/api/workers")
    online = [w for w in workers if w["online"]]
    if not online:
        raise RuntimeError("没有在线 Worker，请先启动 worker")
    print(f"在线 Worker：{', '.join(w['id'] for w in online)}")

    package = upload_package(api, Path(args.package))
    datasource = find_datasource(api, "本地示例库")
    print(f"数据源：{datasource['name']} -> {datasource['url_preview']}")

    scenarios = [
        lambda: scenario_basic(api, args.mock, package["id"], datasource["id"]),
        lambda: scenario_retry(api, args.mock_429, package["id"], datasource["id"]),
        lambda: scenario_pause(api, args.mock, package["id"], datasource["id"]),
    ]
    batch_ids = []
    for scenario in scenarios:
        batch_ids.append(scenario())

    print("\n全部场景通过：", batch_ids)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:  # noqa: BLE001 - 冒烟脚本直接打印失败原因
        print(f"\n验证失败：{exc}", file=sys.stderr)
        raise SystemExit(1)
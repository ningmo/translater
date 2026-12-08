"""阶段 5 端到端验证：定时调度、实时进度（SSE）、数据导出。

前置：mock 站点、后端、Worker 均已启动。

场景：
  A. interval 调度（10s）自动触发批次，防重入生效，等待批次成功。
  B. 订阅批次 SSE 事件流，运行期间收到 progress/batch 事件。
  C. 批次完成后导出 CSV / JSONL，行数与目标库一致，下载内容可解析。
"""

from __future__ import annotations

import argparse
import csv
import io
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

    def delete(self, path, **kwargs):
        return self.request("DELETE", path, **kwargs)


def ensure_package(api: Api, zip_path: Path) -> dict:
    try:
        with zip_path.open("rb") as handle:
            return api.post("/api/packages", files={"file": (zip_path.name, handle, "application/zip")})
    except RuntimeError as exc:
        if "409" not in str(exc):
            raise
    listing = api.get("/api/packages", params={"q": "demo_product_search"})
    return next(item for item in listing["items"] if item["name"] == "demo_product_search")


def wait_success(api: Api, batch_id: int, *, timeout: float = 240.0) -> dict:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        detail = api.get(f"/api/batches/{batch_id}")
        if detail["status"] != last:
            print(f"  批次 {batch_id}：{detail['status']} 记录 {detail['record_count']}")
            last = detail["status"]
        if detail["status"] in TERMINAL:
            return detail
        time.sleep(1)
    raise TimeoutError(f"批次 {batch_id} 超时")


def scenario_schedule(api: Api, package_id: int, datasource_id: int, mock: str) -> int:
    print("\n[A] interval 调度自动触发")
    task = api.post(
        "/api/tasks",
        json={
            "name": "e2e-调度触发",
            "package_id": package_id,
            "params": {"api_base": mock, "category": ["electronics"], "page_delay": 0},
            "data_source_id": datasource_id,
            "target_table": "e2e_p5_schedule",
            "timeout_s": 300,
            "split_strategy": {"probe": True, "static": False, "dimensions": [], "max_shards": 20},
        },
    )

    created = api.post(
        "/api/schedules",
        json={"task_id": task["id"], "kind": "interval", "expr": "10", "skip_if_running": True},
    )
    print(f"  调度 {created['id']} 已创建，下次运行 {created['next_run_at']}")

    # 等待调度触发批次（10s 间隔 + 扫描延迟）
    deadline = time.time() + 60
    batch_id = None
    while time.time() < deadline:
        batches = api.get(f"/api/tasks/{task['id']}/batches", params={"limit": 5})
        if batches["total"] >= 1:
            batch_id = batches["items"][0]["id"]
            break
        time.sleep(1)
    if batch_id is None:
        raise TimeoutError("调度未在 60s 内触发批次")
    print(f"  ✓ 调度触发批次 {batch_id}")

    detail = wait_success(api, batch_id)
    if detail["status"] != "success":
        raise AssertionError(f"调度触发的批次未成功：{detail['status']}")
    if detail["trigger_kind"] != "schedule":
        raise AssertionError(f"批次触发方式应为 schedule，实际 {detail['trigger_kind']}")

    schedules = api.get("/api/schedules", params={"task_id": task["id"]})
    row = next(item for item in schedules if item["id"] == created["id"])
    if row["last_batch_id"] != batch_id:
        raise AssertionError(f"调度未记录 last_batch_id：{row['last_batch_id']}")
    print(f"  ✓ 批次由调度触发，调度记录 last_batch_id={row['last_batch_id']}")

    api.delete(f"/api/schedules/{created['id']}")
    print("  ✓ 已清理调度（避免后续重复触发）")
    return batch_id


def collect_events(api: Api, batch_id: int, *, seconds: float) -> list[dict]:
    events: list[dict] = []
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


def scenario_events(api: Api, package_id: int, datasource_id: int, mock: str) -> None:
    print("\n[B] SSE 实时进度事件")
    task = api.post(
        "/api/tasks",
        json={
            "name": "e2e-实时进度",
            "package_id": package_id,
            "params": {"api_base": mock, "category": ["books"], "page_delay": 0.05},
            "data_source_id": datasource_id,
            "target_table": "e2e_p5_events",
            "timeout_s": 300,
            "split_strategy": {"probe": True, "static": False, "dimensions": [], "max_shards": 20},
        },
    )
    batch = api.post(f"/api/tasks/{task['id']}/run")

    # 先订阅再等抓取进行
    import threading

    events: list[dict] = []

    def listen():
        events.extend(collect_events(api, batch["id"], seconds=20))

    thread = threading.Thread(target=listen)
    thread.start()
    detail = wait_success(api, batch["id"])
    thread.join()

    kinds = {event.get("type") for event in events}
    if detail["status"] != "success":
        raise AssertionError(f"批次未成功：{detail['status']}")
    if "progress" not in kinds:
        raise AssertionError(f"未收到 progress 事件，实际事件类型：{kinds}")
    if "batch" not in kinds:
        raise AssertionError(f"未收到 batch 事件，实际事件类型：{kinds}")
    progress_events = [e for e in events if e.get("type") == "progress"]
    print(f"  ✓ 收到 {len(events)} 个事件（progress {len(progress_events)} 个，batch {len(events) - len(progress_events)} 个）")


def scenario_export(api: Api, batch_id: int) -> None:
    print("\n[C] 数据导出 CSV / JSONL")
    for fmt in ("csv", "jsonl"):
        result = api.post("/api/exports", json={"format": fmt, "batch_id": batch_id})
        if result["rows"] != EXPECTED:
            raise AssertionError(f"{fmt} 导出行数 {result['rows']} != {EXPECTED}")

        download = api.session.get(f"{api.base}{result['download_url']}", timeout=60)
        if download.status_code != 200:
            raise AssertionError(f"{fmt} 下载失败：{download.status_code}")
        if fmt == "csv":
            rows = list(csv.reader(io.StringIO(download.content.decode("utf-8-sig"))))
            if len(rows) - 1 != EXPECTED:
                raise AssertionError(f"CSV 数据行 {len(rows) - 1} != {EXPECTED}")
            header = rows[0]
            if "item_id" not in header or "_batch_id" not in header:
                raise AssertionError(f"CSV 表头缺少系统字段：{header}")
        else:
            lines = [line for line in download.text.splitlines() if line.strip()]
            if len(lines) != EXPECTED:
                raise AssertionError(f"JSONL 行数 {len(lines)} != {EXPECTED}")
            first = json.loads(lines[0])
            if int(first["_batch_id"]) != batch_id:
                raise AssertionError("JSONL 首行 _batch_id 不匹配")
        print(f"  ✓ {fmt.upper()} 导出 {result['rows']} 行（{result['file_size']} 字节），内容校验通过")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--api", default="http://127.0.0.1:8000")
    parser.add_argument("--mock", default="http://127.0.0.1:8899")
    parser.add_argument("--package", default="dist/demo_crawler.zip")
    args = parser.parse_args()

    api = Api(args.api)
    print(f"后端在线：{api.get('/api/health')}")
    workers = [w for w in api.get("/api/workers") if w["online"]]
    if not workers:
        raise RuntimeError("没有在线 Worker")
    print(f"在线 Worker：{', '.join(w['id'] for w in workers)}")

    package = ensure_package(api, Path(args.package))
    datasource = next(d for d in api.get("/api/datasources") if d["name"] == "本地示例库")

    batch_id = scenario_schedule(api, package["id"], datasource["id"], args.mock)
    scenario_events(api, package["id"], datasource["id"], args.mock)
    scenario_export(api, batch_id)
    print("\n阶段 5 验证通过。")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:  # noqa: BLE001
        print(f"\n验证失败：{exc}", file=sys.stderr)
        raise SystemExit(1)
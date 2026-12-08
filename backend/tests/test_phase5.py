import json
import time

from app.models import utcnow
from app.services.progress import hub
from app.services.scheduler import ScheduleError, parse_next_run

from .helpers import build_zip, upload


def make_task(client, tmp_path, name="p5-task", table="p5_items"):
    response = client.post(
        "/api/datasources",
        json={"name": f"ds-{name}", "kind": "file", "conn": {"path": str(tmp_path / "out")}, "skip_test": True},
    )
    datasource = response.json()
    package = upload(client, build_zip(tmp_path)).json()
    task = client.post(
        "/api/tasks",
        json={
            "name": name,
            "package_id": package["id"],
            "params": {"keyword": "x"},
            "data_source_id": datasource["id"],
            "target_table": table,
        },
    ).json()
    return task


def test_parse_next_run_variants():
    base = utcnow().replace(microsecond=0)
    assert parse_next_run("cron", "0 9 * * *", base=base) is not None
    interval = parse_next_run("interval", "30", base=base)
    assert (interval - base).total_seconds() == 30
    moment = parse_next_run("once", base.isoformat())
    assert moment == base

    for kind, expr in (("cron", "bad"), ("interval", "abc"), ("interval", "1"), ("once", "nope")):
        try:
            parse_next_run(kind, expr)
        except ScheduleError:
            pass
        else:
            raise AssertionError(f"{kind}/{expr} 应当被拒绝")


def test_schedule_crud_and_validation(client, tmp_path):
    task = make_task(client, tmp_path)

    created = client.post(
        "/api/schedules",
        json={"task_id": task["id"], "kind": "interval", "expr": "60"},
    )
    assert created.status_code == 201, created.text
    schedule = created.json()
    assert schedule["target_name"] == task["name"]
    assert schedule["next_run_at"] is not None

    bad = client.post("/api/schedules", json={"task_id": task["id"], "kind": "cron", "expr": "not-cron"})
    assert bad.status_code == 400

    updated = client.patch(f"/api/schedules/{schedule['id']}", json={"enabled": False}).json()
    assert updated["enabled"] is False

    listing = client.get(f"/api/schedules?task_id={task['id']}").json()
    assert len(listing) == 1

    assert client.delete(f"/api/schedules/{schedule['id']}").status_code == 204


def test_scheduler_triggers_interval_batch(client, tmp_path, db_session):
    task = make_task(client, tmp_path)
    created = client.post(
        "/api/schedules",
        json={"task_id": task["id"], "kind": "interval", "expr": "5"},
    ).json()

    from app.services.scheduler import trigger_due_schedules

    # 未到期不触发
    assert trigger_due_schedules(db_session) == []

    # 拉到到期时间后触发一次
    from app.models import Schedule

    schedule = db_session.get(Schedule, created["id"])
    schedule.next_run_at = utcnow()
    db_session.commit()

    batches = trigger_due_schedules(db_session)
    assert len(batches) == 1
    assert batches[0] > 0

    refreshed = db_session.get(Schedule, created["id"])
    assert refreshed.next_run_at is not None  # interval 重新计算了下次时间
    assert refreshed.last_batch_id == batches[0]

    # 防重入：把 next_run_at 再次拉到到期，任务有进行中批次时应跳过
    schedule = db_session.get(Schedule, created["id"])
    schedule.next_run_at = utcnow()
    db_session.commit()
    assert trigger_due_schedules(db_session) == []
    status_row = db_session.get(Schedule, created["id"])
    assert "skipped" in (status_row.last_status or "")


def test_scheduler_once_and_skip_disabled(client, tmp_path, db_session):
    task = make_task(client, tmp_path)
    created = client.post(
        "/api/schedules",
        json={"task_id": task["id"], "kind": "once", "expr": utcnow().isoformat()},
    ).json()

    from app.models import Schedule
    from app.services.scheduler import trigger_due_schedules

    batches = trigger_due_schedules(db_session)
    assert len(batches) == 1

    schedule = db_session.get(Schedule, created["id"])
    assert schedule.next_run_at is None  # once 执行后不再触发

    again = trigger_due_schedules(db_session)
    assert again == []


def test_progress_hub_publish_and_history():
    received = []
    hub.publish(123, {"type": "progress", "shard_id": 1, "data": {"done": 5}})
    events = hub.history(123)
    assert len(events) == 1
    assert events[0]["data"]["done"] == 5


def test_export_csv_and_download(client, tmp_path):
    task = make_task(client, tmp_path, table="p5_export")
    batch = client.post(f"/api/tasks/{task['id']}/run").json()
    worker_id = client.post(
        "/api/workers/register",
        json={"hostname": "h", "platform": "t", "tags": [], "slots": 1},
    ).json()["id"]
    job = client.post(
        "/api/workers/claim", json={"worker_id": worker_id, "tags": [], "slots": 1}
    ).json()["shards"][0]
    client.post(
        f"/api/workers/shards/{job['shard_id']}/finish",
        json={
            "worker_id": worker_id,
            "status": "success",
            "records": 3,
            "checkpoint": {},
            "schema_def": {"columns": [{"name": "item_id", "type": "bigint"}], "primary_key": ["item_id"]},
        },
    )

    out_dir = tmp_path / "out"
    out_dir.mkdir(exist_ok=True)
    (out_dir / "p5_export.jsonl").write_text(
        "\n".join(
            json.dumps({"item_id": i, "_batch_id": batch["id"]}) for i in range(3)
        ),
        encoding="utf-8",
    )

    exported = client.post(
        "/api/exports",
        json={"format": "csv", "batch_id": batch["id"]},
    )
    assert exported.status_code == 200, exported.text
    data = exported.json()
    assert data["rows"] == 3
    assert data["format"] == "csv"

    download = client.get(data["download_url"])
    assert download.status_code == 200
    body = download.content.decode("utf-8-sig")
    assert body.splitlines()[0] == "item_id,_batch_id"
    assert len(body.splitlines()) == 4

    jsonl = client.post("/api/exports", json={"format": "jsonl", "batch_id": batch["id"]})
    assert jsonl.status_code == 200
    assert jsonl.json()["rows"] == 3

    missing = client.post("/api/exports", json={"format": "csv"})
    assert missing.status_code == 400


def test_sse_stream_endpoint(client, tmp_path):
    task = make_task(client, tmp_path, table="p5_sse")
    batch = client.post(f"/api/tasks/{task['id']}/run").json()

    hub.publish(batch["id"], {"type": "progress", "shard_id": 1, "data": {"done": 1}})

    with client.stream("GET", f"/api/batches/{batch['id']}/events") as response:
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/event-stream")
        chunks = []
        start = time.time()
        for chunk in response.iter_text():
            chunks.append(chunk)
            if any('"type": "progress"' in c or '"type":"progress"' in c for c in chunks):
                break
            if time.time() - start > 20:
                break
    text = "".join(chunks)
    assert "progress" in text

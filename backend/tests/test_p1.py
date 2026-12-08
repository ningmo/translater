import time
from pathlib import Path

from app.config import settings
from app.main import app
from app.services.triggers import scan_file_triggers

from .helpers import build_zip, upload


def _datasource(client, tmp_path):
    response = client.post(
        "/api/datasources",
        json={"name": "p1-files", "kind": "file", "conn": {"path": str(tmp_path / "p1")}, "skip_test": True},
    )
    assert response.status_code == 201, response.text
    return response.json()


def _task(client, tmp_path, *, name, table, params=None):
    datasource = _datasource(client, tmp_path)
    package = upload(client, build_zip(tmp_path)).json()
    response = client.post(
        "/api/tasks",
        json={
            "name": name,
            "package_id": package["id"],
            "params": params or {"keyword": "x"},
            "data_source_id": datasource["id"],
            "target_table": table,
        },
    )
    assert response.status_code == 201, response.text
    return response.json()


def _worker(client):
    return client.post(
        "/api/workers/register",
        json={"hostname": "h", "platform": "t", "tags": [], "slots": 4},
    ).json()["id"]


def _claim(client, worker_id):
    return client.post(
        "/api/workers/claim", json={"worker_id": worker_id, "tags": [], "slots": 1}
    ).json()["shards"][0]


def _finish(client, worker_id, shard_id, records=3, status="success", **extra):
    payload = {"worker_id": worker_id, "status": status, "records": records, "checkpoint": {}}
    payload.update(extra)
    response = client.post(f"/api/workers/shards/{shard_id}/finish", json=payload)
    assert response.status_code == 200, response.text


def _wait_batch(client, batch_id, timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        batch = client.get(f"/api/batches/{batch_id}").json()
        if batch["status"] in {"running", "success", "failed", "partial", "cancelled"}:
            return batch
        time.sleep(0.2)
    raise TimeoutError(batch_id)


def test_backfill_creates_batches_per_day(client, tmp_path):
    task = _task(client, tmp_path, name="p1-backfill", table="p1_backfill")
    response = client.post(
        f"/api/tasks/{task['id']}/backfill",
        json={"date_from": "2026-01-01", "date_to": "2026-01-03", "step_days": 1, "param_name": "keyword"},
    )
    assert response.status_code == 201, response.text
    backfill = response.json()
    assert backfill["total_batches"] == 3
    assert len(backfill["batch_ids"]) == 3

    batch = _wait_batch(client, backfill["batch_ids"][0])
    assert batch["trigger_kind"] == "backfill"
    assert batch["backfill_id"] == backfill["id"]
    assert batch["params_snapshot"]["keyword"] == "2026-01-01"
    assert batch["status"] == "running"

    listing = client.get(f"/api/tasks/{task['id']}/backfills").json()
    assert len(listing) == 1
    assert sorted(listing[0]["batch_ids"]) == sorted(backfill["batch_ids"])

    bad_param = client.post(
        f"/api/tasks/{task['id']}/backfill",
        json={"date_from": "2026-01-01", "date_to": "2026-01-02", "param_name": "nope"},
    )
    assert bad_param.status_code == 400
    reversed_range = client.post(
        f"/api/tasks/{task['id']}/backfill",
        json={"date_from": "2026-02-01", "date_to": "2026-01-01", "param_name": "keyword"},
    )
    assert reversed_range.status_code == 400


def test_webhook_trigger_fires_batch(client, tmp_path, monkeypatch):
    task = _task(client, tmp_path, name="p1-hook", table="p1_hook")
    created = client.post(
        "/api/triggers",
        json={"name": "hook-1", "task_id": task["id"], "kind": "webhook", "params": {"keyword": "from-hook"}},
    )
    assert created.status_code == 201, created.text
    trigger = created.json()
    assert trigger["webhook_url"] == f"/api/hooks/{trigger['token']}"

    monkeypatch.setattr(settings, "auth_token", "secret-token")
    # webhook 用自身 token 鉴权，不受平台令牌影响
    fired = client.post(f"/api/hooks/{trigger['token']}", json={})
    assert fired.status_code == 200, fired.text
    assert client.get("/api/tasks").status_code == 401
    monkeypatch.setattr(settings, "auth_token", "")

    batch = _wait_batch(client, fired.json()["batch_id"])
    assert batch["trigger_kind"] == "webhook"
    assert batch["params_snapshot"]["keyword"] == "from-hook"

    assert client.post("/api/hooks/not-a-token", json={}).status_code == 404

    disabled = client.patch(f"/api/triggers/{trigger['id']}", json={"enabled": False}).json()
    assert disabled["enabled"] is False
    assert client.post(f"/api/hooks/{trigger['token']}", json={}).status_code == 404


def test_file_trigger_scans_new_files(client, tmp_path, db_session, storage):
    task = _task(client, tmp_path, name="p1-file", table="p1_file")
    watch = tmp_path / "watch"
    watch.mkdir()

    created = client.post(
        "/api/triggers",
        json={
            "name": "file-1",
            "task_id": task["id"],
            "kind": "file",
            "directory": str(watch),
            "pattern": "*.csv",
            "param_name": "keyword",
        },
    )
    assert created.status_code == 201, created.text
    trigger = created.json()

    (watch / "a.csv").write_text("id,name\n1,a\n", encoding="utf-8")
    fired = scan_file_triggers(db_session, None, None)
    assert fired == 1

    batches = client.get(f"/api/tasks/{task['id']}/batches").json()["items"]
    assert len(batches) == 1
    batch = client.get(f"/api/batches/{batches[0]['id']}").json()
    assert batch["params_snapshot"]["keyword"] == str((watch / "a.csv").resolve())
    assert batch["trigger_kind"] == "file"

    # 同一个文件不会重复触发
    assert scan_file_triggers(db_session, None, None) == 0
    assert len(client.get(f"/api/tasks/{task['id']}/batches").json()["items"]) == 1

    refreshed = next(item for item in client.get("/api/triggers").json() if item["id"] == trigger["id"])
    assert refreshed["last_status"].startswith("batch:")


def test_trigger_validation(client, tmp_path):
    task = _task(client, tmp_path, name="p1-trigger-validate", table="p1_tv")
    no_target = client.post("/api/triggers", json={"name": "x", "kind": "webhook"})
    assert no_target.status_code == 400

    workflow = client.post(
        "/api/workflows",
        json={
            "name": "p1-wf",
            "dag": {"nodes": [{"id": "n1", "task_id": task["id"]}]},
        },
    ).json()
    file_on_workflow = client.post(
        "/api/triggers",
        json={
            "name": "x",
            "kind": "file",
            "workflow_id": workflow["id"],
            "directory": str(tmp_path),
        },
    )
    assert file_on_workflow.status_code == 400


def test_workflow_outputs_render_in_downstream_params(client, tmp_path):
    datasource = _datasource(client, tmp_path)
    package = upload(client, build_zip(tmp_path)).json()
    first = client.post(
        "/api/tasks",
        json={
            "name": "p1-out-a",
            "package_id": package["id"],
            "params": {"keyword": "a"},
            "data_source_id": datasource["id"],
            "target_table": "p1_out_a",
        },
    ).json()
    second = client.post(
        "/api/tasks",
        json={
            "name": "p1-out-b",
            "package_id": package["id"],
            "params": {"keyword": "b"},
            "data_source_id": datasource["id"],
            "target_table": "p1_out_b",
        },
    ).json()

    workflow = client.post(
        "/api/workflows",
        json={
            "name": "p1-outputs",
            "dag": {
                "nodes": [
                    {"id": "a", "task_id": first["id"]},
                    {"id": "b", "task_id": second["id"], "depends_on": ["a"],
                     "params_override": {"keyword": "${a.rows}"}},
                ]
            },
        },
    ).json()
    run = client.post(f"/api/workflows/{workflow['id']}/run").json()

    worker_id = _worker(client)
    _finish(client, worker_id, _claim(client, worker_id)["shard_id"], records=3)

    job = _claim(client, worker_id)
    batch_b = client.get(f"/api/batches/{job['batch_id']}").json()
    assert batch_b["params_snapshot"]["keyword"] == "3"

    _finish(client, worker_id, job["shard_id"], records=2)

    detail = client.get(f"/api/workflow-runs/{run['id']}").json()
    nodes = {node["id"]: node for node in detail["nodes"]}
    assert details_status(detail) == "success"
    assert nodes["a"]["outputs"]["rows"] == 3
    assert nodes["a"]["outputs"]["table"] == "p1_out_a"
    assert nodes["b"]["outputs"]["rows"] == 2


def details_status(detail):
    return detail["status"]
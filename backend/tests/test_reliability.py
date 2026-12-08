import time
from datetime import timedelta

from app.models import RuntimeLease, WorkflowRun, utcnow
from app.services.lease import acquire_lease
from app.services.workflow import scan_timed_out_runs

from .helpers import build_zip, upload


def _datasource(client, tmp_path):
    response = client.post(
        "/api/datasources",
        json={"name": "rel-files", "kind": "file", "conn": {"path": str(tmp_path / "rel")}, "skip_test": True},
    )
    assert response.status_code == 201, response.text
    return response.json()


def _task(client, tmp_path, name="rel-task", table="rel_items"):
    datasource = _datasource(client, tmp_path)
    package = upload(client, build_zip(tmp_path)).json()
    response = client.post(
        "/api/tasks",
        json={
            "name": name,
            "package_id": package["id"],
            "params": {"keyword": "x"},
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


def _run(client, task_id):
    response = client.post(f"/api/tasks/{task_id}/run")
    assert response.status_code == 201, response.text
    return client.get(f"/api/batches/{response.json()['id']}").json()


def test_shard_heartbeat_keeps_lease_and_reports_cancel(client, tmp_path):
    task = _task(client, tmp_path)
    batch = _run(client, task["id"])
    worker_id = _worker(client)
    shard = _claim(client, worker_id)

    response = client.post(
        f"/api/workers/shards/{shard['shard_id']}/heartbeat",
        json={"worker_id": worker_id},
    )
    assert response.status_code == 200
    assert response.json()["cancel"] is False

    client.post(f"/api/batches/{batch['id']}/pause")
    response = client.post(
        f"/api/workers/shards/{shard['shard_id']}/heartbeat",
        json={"worker_id": worker_id},
    )
    assert response.json()["cancel"] is True

    client.post(f"/api/batches/{batch['id']}/resume")
    _finish(client, worker_id, shard["shard_id"])


def test_workflow_pause_resume_cancel(client, tmp_path):
    task = _task(client, tmp_path, name="rel-wf", table="rel_wf")
    workflow = client.post(
        "/api/workflows",
        json={"name": "rel-wf", "dag": {"nodes": [{"id": "n1", "task_id": task["id"]}]}},
    ).json()
    run = client.post(f"/api/workflows/{workflow['id']}/run").json()
    worker_id = _worker(client)
    shard = _claim(client, worker_id)

    paused = client.post(f"/api/workflow-runs/{run['id']}/pause")
    assert paused.status_code == 200, paused.text
    assert paused.json()["status"] == "paused"

    # 模拟 Worker 收到暂停信号后停下分片
    _finish(client, worker_id, shard["shard_id"], status="cancelled", records=0)

    resumed = client.post(f"/api/workflow-runs/{run['id']}/resume")
    assert resumed.status_code == 200, resumed.text
    assert resumed.json()["status"] == "running"

    shard2 = _claim(client, worker_id)
    _finish(client, worker_id, shard2["shard_id"])
    detail = client.get(f"/api/workflow-runs/{run['id']}").json()
    assert detail["status"] == "success"

    # 取消另一个运行
    run2 = client.post(f"/api/workflows/{workflow['id']}/run").json()
    cancelled = client.post(f"/api/workflow-runs/{run2['id']}/cancel")
    assert cancelled.status_code == 200, cancelled.text
    assert cancelled.json()["status"] == "cancelled"
    assert all(node["status"] in ("cancelled", "success") for node in cancelled.json()["nodes"])


def test_workflow_timeout_terminates_run(client, tmp_path, db_session):
    task = _task(client, tmp_path, name="rel-timeout", table="rel_timeout")
    workflow = client.post(
        "/api/workflows",
        json={
            "name": "rel-timeout",
            "timeout_s": 1,
            "dag": {"nodes": [{"id": "n1", "task_id": task["id"]}]},
        },
    ).json()
    run = client.post(f"/api/workflows/{workflow['id']}/run").json()

    stored = db_session.get(WorkflowRun, run["id"])
    stored.started_at = utcnow() - timedelta(seconds=10)
    db_session.commit()

    assert scan_timed_out_runs(db_session) == 1
    detail = client.get(f"/api/workflow-runs/{run['id']}").json()
    assert detail["status"] == "failed"
    assert "超时" in (detail["error"] or "")


def test_runtime_lease_exclusivity(db_session):
    owner_a = "worker-a"
    owner_b = "worker-b"
    assert acquire_lease(db_session, "scheduler", owner_a, 60) is True
    assert acquire_lease(db_session, "scheduler", owner_a, 60) is True
    assert acquire_lease(db_session, "scheduler", owner_b, 60) is False

    lease = db_session.get(RuntimeLease, "scheduler")
    lease.expires_at = utcnow() - timedelta(seconds=1)
    db_session.commit()
    assert acquire_lease(db_session, "scheduler", owner_b, 60) is True


def test_finish_saves_full_log(client, tmp_path):
    task = _task(client, tmp_path, name="rel-log", table="rel_log")
    run = _run(client, task["id"])
    worker_id = _worker(client)
    shard = _claim(client, worker_id)
    _finish(client, worker_id, shard["shard_id"], log_text="hello log line\nsecond line")

    attempts = client.get(f"/api/batches/shards/{shard['shard_id']}/attempts").json()
    assert attempts[0]["log_uri"]

    log = client.get(f"/api/batches/attempts/{attempts[0]['id']}/log")
    assert log.status_code == 200
    assert "hello log line" in log.text


def test_async_export_job(client, tmp_path):
    task = _task(client, tmp_path, name="rel-export", table="rel_export")
    run = _run(client, task["id"])
    worker_id = _worker(client)
    _finish(client, worker_id, _claim(client, worker_id)["shard_id"])

    out_dir = tmp_path / "rel"
    out_dir.mkdir(exist_ok=True)
    (out_dir / "rel_export.jsonl").write_text(
        '{"item_id": 1, "_batch_id": %d}\n{"item_id": 2, "_batch_id": %d}\n'
        % (run["id"], run["id"]),
        encoding="utf-8",
    )

    response = client.post(
        "/api/exports",
        json={"format": "csv", "batch_id": run["id"], "wait": False},
    )
    assert response.status_code == 200, response.text
    job = response.json()
    assert job["status"] in ("pending", "running", "success")

    deadline = time.time() + 10
    while time.time() < deadline:
        job = client.get(f"/api/exports/jobs/{job['id']}").json()
        if job["status"] in ("success", "failed"):
            break
        time.sleep(0.2)
    assert job["status"] == "success", job
    assert job["rows"] == 2
    download = client.get(job["download_url"])
    assert download.status_code == 200

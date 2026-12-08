from datetime import timedelta

from app.models import Shard, utcnow

from .helpers import build_zip, upload


def create_file_datasource(client, tmp_path, name="files"):
    response = client.post(
        "/api/datasources",
        json={"name": name, "kind": "file", "conn": {"path": str(tmp_path / "out")}, "skip_test": True},
    )
    assert response.status_code == 201, response.text
    return response.json()


def create_task(client, tmp_path, *, retry_policy=None, target_table="demo_items"):
    datasource = create_file_datasource(client, tmp_path)
    package = upload(client, build_zip(tmp_path)).json()
    payload = {
        "name": "demo 任务",
        "package_id": package["id"],
        "params": {"keyword": "phone"},
        "data_source_id": datasource["id"],
        "target_table": target_table,
    }
    if retry_policy:
        payload["retry_policy"] = retry_policy
    response = client.post("/api/tasks", json=payload)
    assert response.status_code == 201, response.text
    return response.json()


def register_worker(client):
    response = client.post(
        "/api/workers/register",
        json={"hostname": "test-host", "platform": "test", "tags": [], "slots": 2},
    )
    assert response.status_code == 200, response.text
    return response.json()["id"]


def claim(client, worker_id, slots=1):
    response = client.post(
        "/api/workers/claim",
        json={"worker_id": worker_id, "tags": [], "slots": slots},
    )
    assert response.status_code == 200, response.text
    return response.json()["shards"]


def run_batch(client, task_id):
    response = client.post(f"/api/tasks/{task_id}/run")
    assert response.status_code == 201, response.text
    # 拆分在后台任务中完成，重新读取以拿到拆分后的批次状态
    return client.get(f"/api/batches/{response.json()['id']}").json()


def finish(client, worker_id, shard_id, **overrides):
    payload = {
        "worker_id": worker_id,
        "status": "success",
        "records": 3,
        "checkpoint": {"page": 2},
        "schema_def": {
            "columns": [
                {"name": "item_id", "type": "bigint", "nullable": False},
                {"name": "keyword", "type": "text", "nullable": True},
            ],
            "primary_key": ["item_id"],
        },
    }
    payload.update(overrides)
    response = client.post(f"/api/workers/shards/{shard_id}/finish", json=payload)
    assert response.status_code == 200, response.text
    return response.json()


def test_task_creation_and_validation(client, tmp_path):
    task = create_task(client, tmp_path)
    assert task["target_table"] == "demo_items"

    bad = client.post(
        "/api/tasks",
        json={
            "name": "x",
            "package_id": task["package_id"],
            "params": {},
            "data_source_id": task["data_source_id"],
        },
    )
    assert bad.status_code == 400
    assert "keyword" in bad.text
    assert task["package_name"] == "demo_task"
    assert task["data_source_name"] == "files"

    listing = client.get("/api/tasks").json()
    assert listing["total"] == 1


def test_datasource_crud_and_test(client, tmp_path):
    response = client.post(
        "/api/datasources",
        json={
            "name": "本地 sqlite",
            "kind": "sqlite",
            "conn": {"path": str(tmp_path / "db.sqlite")},
        },
    )
    assert response.status_code == 201, response.text
    data_source = response.json()
    assert "sqlite" in data_source["url_preview"]

    tested = client.post(
        "/api/datasources/test",
        json={"kind": "sqlite", "conn": {"path": str(tmp_path / "db.sqlite")}},
    )
    assert tested.json()["ok"] is True

    unknown = client.post("/api/datasources", json={"name": "x", "kind": "oracle", "conn": {}})
    assert unknown.status_code == 400


def test_success_flow_and_dataset(client, tmp_path, db_session):
    task = create_task(client, tmp_path)
    batch = run_batch(client, task["id"])
    assert batch["status"] == "running"

    worker_id = register_worker(client)
    jobs = claim(client, worker_id)
    assert len(jobs) == 1
    job = jobs[0]
    assert job["sink"]["kind"] == "file"
    assert job["sink"]["table"] == "demo_items"
    assert job["sink"]["system_values"]["_batch_id"] == batch["id"]
    assert job["params"]["keyword"] == "phone"
    assert job["package"]["download_url"].endswith("/download")

    progress = client.post(
        f"/api/workers/shards/{job['shard_id']}/progress",
        json={"worker_id": worker_id, "done": 2, "checkpoint": {"page": 2}},
    ).json()
    assert progress["cancel"] is False

    result = finish(client, worker_id, job["shard_id"])
    assert result["status"] == "success"

    detail = client.get(f"/api/batches/{batch['id']}").json()
    assert detail["status"] == "success"
    assert detail["record_count"] == 3
    assert detail["shards"][0]["status"] == "success"
    assert detail["shards"][0]["checkpoint"] == {"page": 2}

    datasets = client.get(f"/api/datasets?task_id={task['id']}").json()
    assert len(datasets) == 1
    assert datasets[0]["table_name"] == "demo_items"
    assert datasets[0]["record_count"] == 3

    attempts = client.get(f"/api/batches/shards/{job['shard_id']}/attempts").json()
    assert attempts[0]["status"] == "success"


def test_retry_then_fail_then_rerun(client, tmp_path, db_session):
    task = create_task(
        client,
        tmp_path,
        retry_policy={"max_attempts": 2, "backoff": "fixed", "base_s": 1, "max_s": 5},
    )
    batch = run_batch(client, task["id"])
    worker_id = register_worker(client)

    job = claim(client, worker_id)[0]
    finish(client, worker_id, job["shard_id"], status="failed", error_type="retryable", error_message="429")

    shard = db_session.get(Shard, job["shard_id"])
    assert shard.status == "retry_wait"
    assert shard.next_retry_at is not None

    shard.next_retry_at = utcnow() - timedelta(seconds=1)
    db_session.commit()

    job2 = claim(client, worker_id)[0]
    assert job2["shard_id"] == job["shard_id"]
    assert job2["attempt"] == 2

    finish(client, worker_id, job2["shard_id"], status="failed", error_type="retryable", error_message="again")
    detail = client.get(f"/api/batches/{batch['id']}").json()
    assert detail["status"] == "failed"
    assert detail["shards"][0]["status"] == "failed"

    retried = client.post(f"/api/batches/{batch['id']}/retry-failed").json()
    assert retried["status"] == "running"
    job3 = claim(client, worker_id)[0]
    assert job3["attempt"] == 1


def test_fatal_error_is_not_retried(client, tmp_path):
    task = create_task(client, tmp_path)
    run_batch(client, task["id"])
    worker_id = register_worker(client)
    job = claim(client, worker_id)[0]
    finish(client, worker_id, job["shard_id"], status="failed", error_type="fatal", error_message="bad params")

    detail = client.get(f"/api/batches/{job['batch_id']}").json()
    assert detail["status"] == "failed"
    assert detail["shards"][0]["status"] == "failed"


def test_pause_and_resume_keeps_checkpoint(client, tmp_path):
    task = create_task(client, tmp_path)
    batch = run_batch(client, task["id"])
    worker_id = register_worker(client)
    job = claim(client, worker_id)[0]

    client.post(
        f"/api/workers/shards/{job['shard_id']}/progress",
        json={"worker_id": worker_id, "done": 5, "checkpoint": {"page": 3}},
    )
    paused = client.post(f"/api/batches/{batch['id']}/pause").json()
    assert paused["status"] == "paused"

    progress = client.post(
        f"/api/workers/shards/{job['shard_id']}/progress",
        json={"worker_id": worker_id, "done": 5, "checkpoint": {"page": 3}},
    ).json()
    assert progress["cancel"] is True

    finish(
        client,
        worker_id,
        job["shard_id"],
        status="cancelled",
        records=5,
        checkpoint={"page": 3},
    )
    detail = client.get(f"/api/batches/{batch['id']}").json()
    assert detail["status"] == "paused"
    assert detail["shards"][0]["status"] == "pending"
    assert detail["shards"][0]["attempt"] == 0
    assert detail["shards"][0]["checkpoint"] == {"page": 3}

    resumed = client.post(f"/api/batches/{batch['id']}/resume").json()
    assert resumed["status"] == "running"
    job2 = claim(client, worker_id)[0]
    assert job2["checkpoint"] == {"page": 3}


def test_cancel_batch(client, tmp_path):
    task = create_task(client, tmp_path)
    batch = run_batch(client, task["id"])
    worker_id = register_worker(client)
    job = claim(client, worker_id)[0]

    cancelled = client.post(f"/api/batches/{batch['id']}/cancel").json()
    assert cancelled["status"] == "cancelled"

    finish(client, worker_id, job["shard_id"], status="cancelled", records=1)
    detail = client.get(f"/api/batches/{batch['id']}").json()
    assert detail["status"] == "cancelled"
    assert detail["shards"][0]["status"] == "cancelled"


def test_watchdog_requeues_stale_shard(client, tmp_path, db_session):
    task = create_task(client, tmp_path)
    run_batch(client, task["id"])
    worker_id = register_worker(client)
    job = claim(client, worker_id)[0]

    shard = db_session.get(Shard, job["shard_id"])
    shard.heartbeat_at = utcnow() - timedelta(minutes=10)
    db_session.commit()

    job2 = claim(client, worker_id)[0]
    assert job2["shard_id"] == job["shard_id"]
    assert job2["attempt"] == 2


def test_batch_preview_from_file(client, tmp_path):
    task = create_task(client, tmp_path)
    batch = run_batch(client, task["id"])
    worker_id = register_worker(client)
    job = claim(client, worker_id)[0]
    finish(client, worker_id, job["shard_id"])

    out_dir = tmp_path / "out"
    out_dir.mkdir(exist_ok=True)
    (out_dir / "demo_items.jsonl").write_text(
        '{"item_id": 1, "keyword": "phone", "_batch_id": %d}\n' % batch["id"],
        encoding="utf-8",
    )

    preview = client.get(f"/api/batches/{batch['id']}/preview").json()
    assert preview["total"] == 1
    assert preview["rows"][0]["item_id"] == 1


def test_trial_preview_runs_package(client, tmp_path):
    task = create_task(client, tmp_path)
    response = client.post(f"/api/tasks/{task['id']}/preview", json={"limit": 2})
    assert response.status_code == 200, response.text
    data = response.json()
    assert len(data["records"]) == 2
    assert data["records"][0]["item_id"] == 0
    assert data["schema_def"]["primary_key"] == ["item_id"]

def test_truncated_shard_splits_at_runtime(client, tmp_path):
    task = create_task(client, tmp_path)
    batch = run_batch(client, task["id"])
    assert batch["status"] == "running"
    assert batch["total_shards"] == 1
    assert batch["split_info"]["mode"] == "none"

    worker_id = register_worker(client)
    job = claim(client, worker_id)[0]
    finish(
        client,
        worker_id,
        job["shard_id"],
        status="failed",
        error_type="truncated",
        error_message="offset too large",
    )

    detail = client.get(f"/api/batches/{batch['id']}").json()
    assert detail["status"] == "running"
    parent = next(shard for shard in detail["shards"] if shard["id"] == job["shard_id"])
    assert parent["status"] == "split"
    children = [shard for shard in detail["shards"] if shard["parent_shard_id"] == parent["id"]]
    assert len(children) == 2
    assert {tuple(child["condition"]["category"]) for child in children} == {("a",), ("b",)}
    assert all(child["split_level"] == 1 for child in children)
    assert detail["split_info"]["dynamic_splits"] == 1

    for _ in range(2):
        child_job = claim(client, worker_id)[0]
        finish(client, worker_id, child_job["shard_id"], records=2)

    final = client.get(f"/api/batches/{batch['id']}").json()
    assert final["status"] == "success"
    assert final["done_shards"] == 2

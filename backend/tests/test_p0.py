from .helpers import build_transform_zip, build_zip, upload, upload_transform


def _datasource(client, tmp_path):
    response = client.post(
        "/api/datasources",
        json={"name": "p0-files", "kind": "file", "conn": {"path": str(tmp_path / "p0")}, "skip_test": True},
    )
    assert response.status_code == 201, response.text
    return response.json()


def _task(client, *, name, package_id, datasource_id, table, params=None):
    response = client.post(
        "/api/tasks",
        json={
            "name": name,
            "package_id": package_id,
            "params": params or {"keyword": "x"},
            "data_source_id": datasource_id,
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


def _finish(client, worker_id, shard_id, status="success", records=3, **extra):
    payload = {"worker_id": worker_id, "status": status, "records": records, "checkpoint": {}}
    payload.update(extra)
    response = client.post(f"/api/workers/shards/{shard_id}/finish", json=payload)
    assert response.status_code == 200, response.text


def _run(client, task_id):
    response = client.post(f"/api/tasks/{task_id}/run")
    assert response.status_code == 201, response.text
    return client.get(f"/api/batches/{response.json()['id']}").json()


def test_batch_replay_and_timeline(client, tmp_path):
    datasource = _datasource(client, tmp_path)
    package = upload(client, build_zip(tmp_path)).json()
    task = _task(client, name="replay-task", package_id=package["id"],
                 datasource_id=datasource["id"], table="p0_replay")
    batch = _run(client, task["id"])
    worker_id = _worker(client)
    _finish(client, worker_id, _claim(client, worker_id)["shard_id"])

    timeline = client.get(f"/api/batches/{batch['id']}/timeline").json()
    assert timeline["batch_id"] == batch["id"]
    assert len(timeline["rows"]) == 1
    row = timeline["rows"][0]
    assert row["status"] == "success"
    assert row["start"] and row["end"]
    assert row["records"] == 3

    replayed = client.post(f"/api/batches/{batch['id']}/replay")
    assert replayed.status_code == 201, replayed.text
    # 拆分在后台任务里完成，重新读取
    new_batch = client.get(f"/api/batches/{replayed.json()['id']}").json()
    assert new_batch["replay_of_id"] == batch["id"]
    assert new_batch["params_snapshot"] == batch["params_snapshot"]
    assert new_batch["status"] == "running"

    job = _claim(client, worker_id)
    assert job["batch_id"] == new_batch["id"]
    _finish(client, worker_id, job["shard_id"])

    # 运行中的批次不能回放
    running = _run(client, task["id"])
    denied = client.post(f"/api/batches/{running['id']}/replay")
    assert denied.status_code == 400


def test_workflow_error_branch_on_success_is_skipped(client, tmp_path):
    datasource = _datasource(client, tmp_path)
    package = upload(client, build_zip(tmp_path)).json()
    crawl = _task(client, name="p0-crawl", package_id=package["id"],
                  datasource_id=datasource["id"], table="p0_crawl")
    notify = _task(client, name="p0-notify", package_id=package["id"],
                   datasource_id=datasource["id"], table="p0_notify")
    dag = {
        "nodes": [
            {"id": "crawl", "task_id": crawl["id"], "on_error": ["notify"]},
            {"id": "notify", "task_id": notify["id"]},
        ]
    }
    workflow = client.post("/api/workflows", json={"name": "p0-ok", "dag": dag}).json()
    run = client.post(f"/api/workflows/{workflow['id']}/run").json()

    worker_id = _worker(client)
    _finish(client, worker_id, _claim(client, worker_id)["shard_id"])

    detail = client.get(f"/api/workflow-runs/{run['id']}").json()
    nodes = {node["id"]: node for node in detail["nodes"]}
    assert detail["status"] == "success"
    assert nodes["crawl"]["status"] == "success"
    assert nodes["notify"]["status"] == "skipped"


def test_workflow_error_branch_runs_on_failure(client, tmp_path):
    datasource = _datasource(client, tmp_path)
    package = upload(client, build_zip(tmp_path)).json()
    transform = upload_transform(client, build_transform_zip(tmp_path)).json()

    crawl = _task(client, name="p0-crawl2", package_id=package["id"],
                  datasource_id=datasource["id"], table="p0_crawl2")
    clean = _task(client, name="p0-clean2", package_id=transform["id"],
                  datasource_id=datasource["id"], table="p0_clean2", params={})
    notify = _task(client, name="p0-notify2", package_id=package["id"],
                   datasource_id=datasource["id"], table="p0_notify2")

    dag = {
        "nodes": [
            {"id": "crawl", "task_id": crawl["id"], "on_error": ["notify"]},
            {"id": "clean", "task_id": clean["id"], "depends_on": ["crawl"]},
            {"id": "notify", "task_id": notify["id"]},
        ]
    }
    workflow = client.post("/api/workflows", json={"name": "p0-fail", "dag": dag}).json()
    run = client.post(f"/api/workflows/{workflow['id']}/run").json()

    worker_id = _worker(client)
    _finish(client, worker_id, _claim(client, worker_id)["shard_id"],
            status="failed", error_type="fatal", error_message="boom")

    detail = client.get(f"/api/workflow-runs/{run['id']}").json()
    nodes = {node["id"]: node for node in detail["nodes"]}
    assert nodes["crawl"]["status"] == "failed"
    assert nodes["clean"]["status"] == "blocked"
    assert nodes["notify"]["status"] == "running"

    job = _claim(client, worker_id)
    assert job["batch_id"] == nodes["notify"]["batch_id"]
    _finish(client, worker_id, job["shard_id"])

    detail = client.get(f"/api/workflow-runs/{run['id']}").json()
    nodes = {node["id"]: node for node in detail["nodes"]}
    assert nodes["notify"]["status"] == "success"
    assert detail["status"] == "failed"

    timeline = client.get(f"/api/workflow-runs/{run['id']}/timeline").json()
    rows = {row["key"]: row for row in timeline["rows"]}
    assert rows["crawl"]["status"] == "failed"
    assert rows["notify"]["status"] == "success"
    assert rows["crawl"]["start"] and rows["crawl"]["end"]


def test_dag_error_branch_validation(client, tmp_path):
    datasource = _datasource(client, tmp_path)
    package = upload(client, build_zip(tmp_path)).json()
    task = _task(client, name="p0-validate", package_id=package["id"],
                 datasource_id=datasource["id"], table="p0_validate")

    unknown = {"nodes": [{"id": "a", "task_id": task["id"], "on_error": ["nope"]}]}
    assert client.post("/api/workflows", json={"name": "bad1", "dag": unknown}).status_code == 400

    self_ref = {"nodes": [{"id": "a", "task_id": task["id"], "on_error": ["a"]}]}
    assert client.post("/api/workflows", json={"name": "bad2", "dag": self_ref}).status_code == 400

    cycle = {
        "nodes": [
            {"id": "a", "task_id": task["id"], "on_error": ["b"]},
            {"id": "b", "task_id": task["id"], "on_error": ["a"]},
        ]
    }
    response = client.post("/api/workflows", json={"name": "bad3", "dag": cycle})
    assert response.status_code == 400
    assert "循环" in response.text
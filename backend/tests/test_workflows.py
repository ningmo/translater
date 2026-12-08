from .helpers import build_transform_zip, build_zip, upload, upload_transform


def _datasource(client, tmp_path):
    response = client.post(
        "/api/datasources",
        json={"name": "wf-files", "kind": "file", "conn": {"path": str(tmp_path / "wf")}, "skip_test": True},
    )
    assert response.status_code == 201, response.text
    return response.json()


def _task(client, *, name, package_id, datasource_id, table, params):
    response = client.post(
        "/api/tasks",
        json={
            "name": name,
            "package_id": package_id,
            "params": params,
            "data_source_id": datasource_id,
            "target_table": table,
        },
    )
    assert response.status_code == 201, response.text
    return response.json()


def make_tasks(client, tmp_path):
    datasource = _datasource(client, tmp_path)
    crawler_pkg = upload(client, build_zip(tmp_path)).json()
    transform_pkg = upload_transform(client, build_transform_zip(tmp_path)).json()

    crawler = _task(
        client,
        name="crawl",
        package_id=crawler_pkg["id"],
        datasource_id=datasource["id"],
        table="wf_crawl",
        params={"keyword": "x"},
    )
    transform = _task(
        client,
        name="clean",
        package_id=transform_pkg["id"],
        datasource_id=datasource["id"],
        table="wf_clean",
        params={},
    )
    return crawler, transform


def make_workflow(client, crawler, transform, *, name="wf"):
    dag = {
        "nodes": [
            {"id": "crawl", "task_id": crawler["id"], "alias": "抓取"},
            {
                "id": "clean",
                "task_id": transform["id"],
                "alias": "清洗",
                "depends_on": ["crawl"],
            },
        ]
    }
    response = client.post("/api/workflows", json={"name": name, "dag": dag})
    assert response.status_code == 201, response.text
    return response.json()


def register(client):
    return client.post(
        "/api/workers/register",
        json={"hostname": "h", "platform": "t", "tags": [], "slots": 4},
    ).json()["id"]


def claim(client, worker_id, slots=1):
    return client.post(
        "/api/workers/claim", json={"worker_id": worker_id, "tags": [], "slots": slots}
    ).json()["shards"]


def finish(client, worker_id, shard_id, status="success", records=1, **extra):
    payload = {"worker_id": worker_id, "status": status, "records": records, "checkpoint": {}}
    payload.update(extra)
    response = client.post(f"/api/workers/shards/{shard_id}/finish", json=payload)
    assert response.status_code == 200, response.text


def run_detail(client, run_id):
    return client.get(f"/api/workflow-runs/{run_id}").json()


def test_dag_validation(client, tmp_path):
    crawler, transform = make_tasks(client, tmp_path)

    cycle = {
        "nodes": [
            {"id": "a", "task_id": crawler["id"], "depends_on": ["b"]},
            {"id": "b", "task_id": transform["id"], "depends_on": ["a"]},
        ]
    }
    resp = client.post("/api/workflows", json={"name": "cycle", "dag": cycle})
    assert resp.status_code == 400
    assert "循环" in resp.text

    lonely_transform = {"nodes": [{"id": "t", "task_id": transform["id"]}]}
    resp = client.post("/api/workflows", json={"name": "bad", "dag": lonely_transform})
    assert resp.status_code == 400
    assert "上游" in resp.text

    missing = {"nodes": [{"id": "x", "task_id": 999999}]}
    resp = client.post("/api/workflows", json={"name": "missing", "dag": missing})
    assert resp.status_code == 400


def test_workflow_end_to_end_with_transform_input(client, tmp_path):
    crawler, transform = make_tasks(client, tmp_path)
    workflow = make_workflow(client, crawler, transform)
    assert workflow["node_count"] == 2

    run = client.post(f"/api/workflows/{workflow['id']}/run")
    assert run.status_code == 201, run.text
    run = run.json()

    detail = run_detail(client, run["id"])
    node_map = {node["id"]: node for node in detail["nodes"]}
    assert node_map["crawl"]["status"] == "running"
    assert node_map["clean"]["status"] == "pending"
    crawl_batch = node_map["crawl"]["batch_id"]
    assert crawl_batch

    worker_id = register(client)
    job = claim(client, worker_id)[0]
    assert job["batch_id"] == crawl_batch
    finish(client, worker_id, job["shard_id"], records=3)

    detail = run_detail(client, run["id"])
    node_map = {node["id"]: node for node in detail["nodes"]}
    assert node_map["crawl"]["status"] == "success"
    assert node_map["clean"]["status"] == "running"
    clean_batch = node_map["clean"]["batch_id"]
    assert clean_batch and clean_batch != crawl_batch

    job = claim(client, worker_id)[0]
    assert job["batch_id"] == clean_batch
    assert job["package"]["manifest"]["type"] == "transform"
    assert job["input"] == {
        "kind": "file",
        "url": "",
        "directory": str(tmp_path / "wf"),
        "table": "wf_crawl",
        "batch_id": crawl_batch,
    }
    finish(client, worker_id, job["shard_id"], records=3)

    detail = run_detail(client, run["id"])
    assert detail["status"] == "success"
    assert all(node["status"] == "success" for node in detail["nodes"])


def test_workflow_failure_and_retry(client, tmp_path):
    crawler, transform = make_tasks(client, tmp_path)
    workflow = make_workflow(client, crawler, transform, name="wf-retry")

    run = client.post(f"/api/workflows/{workflow['id']}/run").json()
    worker_id = register(client)
    finish(client, worker_id, claim(client, worker_id)[0]["shard_id"])

    job = claim(client, worker_id)[0]
    finish(client, worker_id, job["shard_id"], status="failed", error_type="fatal", error_message="boom")

    detail = run_detail(client, run["id"])
    node_map = {node["id"]: node for node in detail["nodes"]}
    assert node_map["crawl"]["status"] == "success"
    assert node_map["clean"]["status"] == "failed"
    assert detail["status"] == "failed"

    retried = client.post(f"/api/workflow-runs/{run['id']}/retry-failed")
    assert retried.status_code == 200, retried.text
    detail = retried.json()
    assert detail["status"] == "running"
    node_map = {node["id"]: node for node in detail["nodes"]}
    assert node_map["clean"]["status"] == "running"
    assert node_map["clean"]["attempts"] == 2

    job = claim(client, worker_id)[0]
    assert job["input"]["batch_id"] == node_map["crawl"]["batch_id"]
    finish(client, worker_id, job["shard_id"])

    detail = run_detail(client, run["id"])
    assert detail["status"] == "success"


def test_workflow_blocked_downstream(client, tmp_path):
    crawler, transform = make_tasks(client, tmp_path)
    third = _task(
        client,
        name="clean2",
        package_id=transform["package_id"],
        datasource_id=transform["data_source_id"],
        table="wf_clean2",
        params={},
    )
    dag = {
        "nodes": [
            {"id": "crawl", "task_id": crawler["id"]},
            {"id": "clean", "task_id": transform["id"], "depends_on": ["crawl"]},
            {"id": "clean2", "task_id": third["id"], "depends_on": ["clean"]},
        ]
    }
    workflow = client.post("/api/workflows", json={"name": "chain", "dag": dag}).json()

    run = client.post(f"/api/workflows/{workflow['id']}/run").json()
    worker_id = register(client)
    finish(client, worker_id, claim(client, worker_id)[0]["shard_id"])

    job = claim(client, worker_id)[0]
    finish(client, worker_id, job["shard_id"], status="failed", error_type="fatal")

    detail = run_detail(client, run["id"])
    node_map = {node["id"]: node for node in detail["nodes"]}
    assert node_map["clean"]["status"] == "failed"
    assert node_map["clean2"]["status"] == "blocked"
    assert detail["status"] == "failed"


def test_workflow_schedule_target(client, tmp_path):
    crawler, transform = make_tasks(client, tmp_path)
    workflow = make_workflow(client, crawler, transform, name="wf-sched")

    created = client.post(
        "/api/schedules",
        json={"workflow_id": workflow["id"], "kind": "interval", "expr": "60"},
    )
    assert created.status_code == 201, created.text
    schedule = created.json()
    assert schedule["target_name"] == "wf-sched"
    assert schedule["workflow_id"] == workflow["id"]
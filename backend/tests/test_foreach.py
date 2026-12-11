from .helpers import build_zip, upload


def _setup(client, tmp_path):
    datasource = client.post(
        "/api/datasources",
        json={"name": "fe-files", "kind": "file", "conn": {"path": str(tmp_path / "fe")}, "skip_test": True},
    ).json()
    package = upload(client, build_zip(tmp_path)).json()
    return datasource, package


def _task(client, package, datasource, name, table):
    return client.post(
        "/api/tasks",
        json={
            "name": name,
            "package_id": package["id"],
            "params": {"keyword": "x"},
            "data_source_id": datasource["id"],
            "target_table": table,
        },
    ).json()


def _worker(client):
    return client.post(
        "/api/workers/register",
        json={"hostname": "h", "platform": "t", "tags": [], "slots": 4},
    ).json()["id"]


def _claim(client, worker):
    return client.post(
        "/api/workers/claim", json={"worker_id": worker, "tags": [], "slots": 1}
    ).json()["shards"][0]


def _finish(client, worker, shard_id, records=2):
    client.post(
        f"/api/workers/shards/{shard_id}/finish",
        json={"worker_id": worker, "status": "success", "records": records, "checkpoint": {}},
    )


def test_foreach_fans_out_and_joins(client, tmp_path):
    datasource, package = _setup(client, tmp_path)
    a = _task(client, package, datasource, "fe-a", "fe_a")
    b = _task(client, package, datasource, "fe-b", "fe_b")

    workflow = client.post(
        "/api/workflows",
        json={
            "name": "fe-workflow",
            "dag": {
                "nodes": [
                    {
                        "id": "a",
                        "task_id": a["id"],
                        "alias": "抓取",
                        "foreach": ["x", "y"],
                        "foreach_param": "keyword",
                    },
                    {"id": "b", "task_id": b["id"], "depends_on": ["a"]},
                ]
            },
        },
    )
    assert workflow.status_code == 201, workflow.text
    workflow = workflow.json()
    run = client.post(f"/api/workflows/{workflow['id']}/run").json()

    detail = client.get(f"/api/workflow-runs/{run['id']}").json()
    node_ids = {node["id"] for node in detail["nodes"]}
    assert node_ids == {"a#1", "a#2", "b"}
    aliases = {node["id"]: node["alias"] for node in detail["nodes"]}
    assert aliases["a#1"].endswith("· x")
    assert aliases["a#2"].endswith("· y")

    worker = _worker(client)
    for _ in range(2):
        job = _claim(client, worker)
        _finish(client, worker, job["shard_id"])

    job = _claim(client, worker)
    _finish(client, worker, job["shard_id"])

    detail = client.get(f"/api/workflow-runs/{run['id']}").json()
    assert detail["status"] == "success"
    nodes = {node["id"]: node for node in detail["nodes"]}
    assert nodes["a#1"]["status"] == "success"
    assert nodes["a#2"]["status"] == "success"
    assert nodes["b"]["status"] == "success"


def test_foreach_validation(client, tmp_path):
    datasource, package = _setup(client, tmp_path)
    task = _task(client, package, datasource, "fe-v", "fe_v")
    bad = client.post(
        "/api/workflows",
        json={
            "name": "fe-bad",
            "dag": {"nodes": [{"id": "a", "task_id": task["id"], "foreach": []}]},
        },
    )
    assert bad.status_code == 400
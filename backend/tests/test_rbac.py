from app.config import settings
from app.models import User
from app.security import hash_password

from .helpers import build_zip, upload


def _add_user(db, username, password, role):
    db.add(
        User(
            username=username,
            password_hash=hash_password(password),
            role=role,
            enabled=True,
        )
    )
    db.commit()


def _login(client, username, password):
    response = client.post("/api/auth/login", json={"username": username, "password": password})
    assert response.status_code == 200, response.text
    return response.json()["token"]


def _headers(token):
    return {"Authorization": f"Bearer {token}"}


def test_login_roles_and_audit(client, db_session, monkeypatch):
    monkeypatch.setattr(settings, "rbac_enabled", True)
    _add_user(db_session, "admin", "admin123", "admin")
    _add_user(db_session, "viewer", "viewer123", "viewer")
    _add_user(db_session, "operator", "operator123", "operator")

    assert client.get("/api/tasks").status_code == 401

    admin_token = _login(client, "admin", "admin123")
    viewer_token = _login(client, "viewer", "viewer123")
    operator_token = _login(client, "operator", "operator123")

    assert client.get("/api/tasks", headers=_headers(viewer_token)).status_code == 200
    assert client.post("/api/groups", json={"name": "x"}, headers=_headers(viewer_token)).status_code == 403

    assert client.get("/api/users", headers=_headers(operator_token)).status_code == 403
    created = client.post(
        "/api/users",
        json={"username": "newbie", "password": "newbie123", "role": "operator"},
        headers=_headers(admin_token),
    )
    assert created.status_code == 201, created.text

    audit = client.get("/api/audit", headers=_headers(admin_token)).json()
    assert any(item["method"] == "POST" and item["path"] == "/api/users" for item in audit)

    bad = client.post("/api/auth/login", json={"username": "admin", "password": "wrong"})
    assert bad.status_code == 401


def test_package_approval_workflow(client, db_session, monkeypatch, tmp_path):
    monkeypatch.setattr(settings, "rbac_enabled", True)
    _add_user(db_session, "admin", "admin123", "admin")
    _add_user(db_session, "viewer", "viewer123", "viewer")
    admin = _headers(_login(client, "admin", "admin123"))
    viewer = _headers(_login(client, "viewer", "viewer123"))

    datasource = client.post(
        "/api/datasources",
        json={"name": "rbac-files", "kind": "file", "conn": {"path": str(tmp_path / "rbac")}, "skip_test": True},
        headers=admin,
    ).json()

    zip_path = build_zip(tmp_path)
    with zip_path.open("rb") as handle:
        uploaded = client.post(
            "/api/packages",
            files={"file": ("pkg.zip", handle, "application/zip")},
            headers=admin,
        )
    assert uploaded.status_code == 201, uploaded.text
    package = uploaded.json()
    assert package["status"] == "pending"

    task_payload = {
        "name": "rbac-task",
        "package_id": package["id"],
        "params": {"keyword": "x"},
        "data_source_id": datasource["id"],
        "target_table": "rbac_items",
    }
    blocked = client.post("/api/tasks", json=task_payload, headers=admin)
    assert blocked.status_code == 400
    assert "审批" in blocked.text

    assert client.post(f"/api/packages/{package['id']}/approve", headers=viewer).status_code == 403
    approved = client.post(f"/api/packages/{package['id']}/approve", headers=admin)
    assert approved.status_code == 200, approved.text
    assert approved.json()["status"] == "approved"
    assert approved.json()["signature"]

    created = client.post("/api/tasks", json=task_payload, headers=admin)
    assert created.status_code == 201, created.text


def test_workflow_when_condition_and_skipped_propagation(client, tmp_path):
    datasource = client.post(
        "/api/datasources",
        json={"name": "when-files", "kind": "file", "conn": {"path": str(tmp_path / "when")}, "skip_test": True},
    ).json()
    package = upload(client, build_zip(tmp_path)).json()

    def make_task(name, table):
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

    a = make_task("when-a", "when_a")
    b = make_task("when-b", "when_b")
    c = make_task("when-c", "when_c")

    workflow = client.post(
        "/api/workflows",
        json={
            "name": "when-true",
            "dag": {
                "nodes": [
                    {"id": "a", "task_id": a["id"]},
                    {"id": "b", "task_id": b["id"], "depends_on": ["a"], "when": "a.rows > 0"},
                ]
            },
        },
    )
    assert workflow.status_code == 201, workflow.text
    workflow = workflow.json()
    run = client.post(f"/api/workflows/{workflow['id']}/run").json()

    worker = client.post(
        "/api/workers/register",
        json={"hostname": "h", "platform": "t", "tags": [], "slots": 4},
    ).json()["id"]
    job = client.post("/api/workers/claim", json={"worker_id": worker, "tags": [], "slots": 1}).json()["shards"][0]
    client.post(
        f"/api/workers/shards/{job['shard_id']}/finish",
        json={"worker_id": worker, "status": "success", "records": 3, "checkpoint": {}},
    )
    detail = client.get(f"/api/workflow-runs/{run['id']}").json()
    a_batch = next(node["batch_id"] for node in detail["nodes"] if node["id"] == "a")
    job = client.post("/api/workers/claim", json={"worker_id": worker, "tags": [], "slots": 1}).json()["shards"][0]
    assert job["batch_id"] != a_batch
    client.post(
        f"/api/workers/shards/{job['shard_id']}/finish",
        json={"worker_id": worker, "status": "success", "records": 3, "checkpoint": {}},
    )
    detail = client.get(f"/api/workflow-runs/{run['id']}").json()
    assert detail["status"] == "success"

    # 条件为假：b 跳过，依赖 b 的 c 也跳过
    workflow2 = client.post(
        "/api/workflows",
        json={
            "name": "when-false",
            "dag": {
                "nodes": [
                    {"id": "a", "task_id": a["id"]},
                    {"id": "b", "task_id": b["id"], "depends_on": ["a"], "when": "a.rows > 100"},
                    {"id": "c", "task_id": c["id"], "depends_on": ["b"]},
                ]
            },
        },
    ).json()
    run2 = client.post(f"/api/workflows/{workflow2['id']}/run").json()
    job = client.post("/api/workers/claim", json={"worker_id": worker, "tags": [], "slots": 1}).json()["shards"][0]
    client.post(
        f"/api/workers/shards/{job['shard_id']}/finish",
        json={"worker_id": worker, "status": "success", "records": 3, "checkpoint": {}},
    )
    detail = client.get(f"/api/workflow-runs/{run2['id']}").json()
    nodes = {node["id"]: node for node in detail["nodes"]}
    assert nodes["b"]["status"] == "skipped"
    assert nodes["c"]["status"] == "skipped"
    assert detail["status"] == "success"

    bad = client.post(
        "/api/workflows",
        json={
            "name": "when-bad",
            "dag": {"nodes": [{"id": "a", "task_id": a["id"], "when": "not a condition"}]},
        },
    )
    assert bad.status_code == 400
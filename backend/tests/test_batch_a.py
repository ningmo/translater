"""Batch A 修复回归：审批签名、last-admin、query token、导出下载精确匹配。"""

from __future__ import annotations

from app.config import settings
from app.models import (
    Batch,
    DataSource,
    ExportJob,
    Task,
    TaskPackage,
    User,
    utcnow,
)
from app.security import create_user_token, hash_password, sign_checksum

from .helpers import build_zip, upload


# --------------------------------------------------------------------------- helpers


def _add_user(db, username, password, role):
    db.add(User(username=username, password_hash=hash_password(password), role=role, enabled=True))
    db.commit()


def _login(client, username, password):
    response = client.post(
        "/api/auth/login", json={"username": username, "password": password}
    )
    assert response.status_code == 200, response.text
    return response.json()["token"]


def _headers(token):
    return {"Authorization": f"Bearer {token}"}


def _datasource(client, tmp_path, admin):
    response = client.post(
        "/api/datasources",
        json={
            "name": "a-files",
            "kind": "file",
            "conn": {"path": str(tmp_path / "a")},
            "skip_test": True,
        },
        headers=admin,
    )
    assert response.status_code == 201, response.text
    return response.json()


# --------------------------------------------------------------------------- 包审批签名


def test_unapproved_package_blocks_task_create_and_trial(client, db_session, monkeypatch, tmp_path):
    monkeypatch.setattr(settings, "rbac_enabled", True)
    _add_user(db_session, "admin", "admin123", "admin")
    admin = _headers(_login(client, "admin", "admin123"))
    datasource = _datasource(client, tmp_path, admin)
    package = upload(client, build_zip(tmp_path), headers=admin).json()

    payload = {
        "name": "a-task",
        "package_id": package["id"],
        "params": {"keyword": "x"},
        "data_source_id": datasource["id"],
        "target_table": "a_items",
    }
    blocked = client.post("/api/tasks", json=payload, headers=admin)
    assert blocked.status_code == 400
    assert "审批" in blocked.text

    # RBAC 开启前遗留的任务 + 未审批包：试运行同样被拒
    legacy_task = Task(
        name="legacy",
        package_id=package["id"],
        params={"keyword": "x"},
        data_source_id=datasource["id"],
        target_table="legacy_items",
        retry_policy={},
        split_strategy={},
    )
    db_session.add(legacy_task)
    db_session.commit()

    blocked_trial = client.post(
        f"/api/tasks/{legacy_task.id}/preview", json={"params": {"keyword": "x"}}, headers=admin
    )
    assert blocked_trial.status_code == 400
    assert "审批" in blocked_trial.text


def test_approved_package_allows_task_and_batch(client, db_session, monkeypatch, tmp_path):
    monkeypatch.setattr(settings, "rbac_enabled", True)
    _add_user(db_session, "admin", "admin123", "admin")
    admin = _headers(_login(client, "admin", "admin123"))
    datasource = _datasource(client, tmp_path, admin)
    package = upload(client, build_zip(tmp_path), headers=admin).json()
    approved = client.post(f"/api/packages/{package['id']}/approve", headers=admin)
    assert approved.status_code == 200
    assert approved.json()["signature"] == sign_checksum(approved.json()["checksum"])

    payload = {
        "name": "ok-task",
        "package_id": package["id"],
        "params": {"keyword": "x"},
        "data_source_id": datasource["id"],
        "target_table": "ok_items",
    }
    created = client.post("/api/tasks", json=payload, headers=admin)
    assert created.status_code == 201, created.text

    run = client.post(f"/api/tasks/{created.json()['id']}/run", headers=admin)
    assert run.status_code == 201, run.text


def test_signature_mismatch_blocks_task(client, db_session, monkeypatch, tmp_path):
    monkeypatch.setattr(settings, "rbac_enabled", True)
    _add_user(db_session, "admin", "admin123", "admin")
    admin = _headers(_login(client, "admin", "admin123"))
    datasource = _datasource(client, tmp_path, admin)
    package = upload(client, build_zip(tmp_path), headers=admin).json()
    client.post(f"/api/packages/{package['id']}/approve", headers=admin)

    # 审批后篡改 checksum（模拟包被替换）
    row = db_session.get(TaskPackage, package["id"])
    row.checksum = "0" * 64
    db_session.commit()

    payload = {
        "name": "sig-task",
        "package_id": package["id"],
        "params": {"keyword": "x"},
        "data_source_id": datasource["id"],
        "target_table": "sig_items",
    }
    blocked = client.post("/api/tasks", json=payload, headers=admin)
    assert blocked.status_code == 400
    assert "篡改" in blocked.text or "签名" in blocked.text


# --------------------------------------------------------------------------- last admin


def test_last_admin_protected_from_demote_and_disable(client, db_session, monkeypatch):
    monkeypatch.setattr(settings, "rbac_enabled", True)
    _add_user(db_session, "root", "root123", "admin")
    _add_user(db_session, "viewer", "viewer123", "viewer")
    admin = _headers(_login(client, "root", "root123"))

    users = client.get("/api/users", headers=admin).json()
    root_id = next(u["id"] for u in users if u["username"] == "root")
    viewer_id = next(u["id"] for u in users if u["username"] == "viewer")

    # 停用最后一个 admin：自停用守卫先拦（400）；若由其他会话操作则走 last-admin 校验
    disabled = client.patch(f"/api/users/{root_id}", json={"enabled": False}, headers=admin)
    assert disabled.status_code == 400

    # 降权最后一个 admin 被拒
    demoted = client.patch(f"/api/users/{root_id}", json={"role": "viewer"}, headers=admin)
    assert demoted.status_code == 400
    assert "管理员" in demoted.text

    # 修改密码（不移除 admin 身份）不受限
    changed = client.patch(f"/api/users/{root_id}", json={"password": "newpass123"}, headers=admin)
    assert changed.status_code == 200

    # 删除 viewer 不受影响
    assert client.delete(f"/api/users/{viewer_id}", headers=admin).status_code == 204


def test_assert_last_admin_deleting_branch(client, db_session):
    """直接单测 deleting=True 分支：最后一个启用 admin 不可删。"""
    from app.api.auth import _assert_last_admin
    from fastapi import HTTPException

    _add_user(db_session, "solo", "solo123", "admin")
    solo = db_session.query(User).filter_by(username="solo").one()

    import pytest

    with pytest.raises(HTTPException) as exc_info:
        _assert_last_admin(db_session, solo, deleting=True)
    assert exc_info.value.status_code == 400

    # 有第二个启用 admin 时不抛
    _add_user(db_session, "solo2", "solo2123", "admin")
    _assert_last_admin(db_session, solo, deleting=True)  # 不应抛

    # 禁用 admin 不计入，删它不受限
    solo2 = db_session.query(User).filter_by(username="solo2").one()
    solo2.enabled = False
    db_session.commit()
    _assert_last_admin(db_session, solo2, deleting=True)  # 不应抛

    # 禁用最后一个启用 admin 也被拒（disable 分支）
    import pytest

    with pytest.raises(HTTPException):
        _assert_last_admin(db_session, solo, disable=True)


def test_second_admin_allows_first_admin_delete(client, db_session, monkeypatch):
    monkeypatch.setattr(settings, "rbac_enabled", True)
    _add_user(db_session, "root", "root123", "admin")
    _add_user(db_session, "root2", "root2123", "admin")
    admin = _headers(_login(client, "root", "root123"))
    admin2 = _headers(_login(client, "root2", "root2123"))

    users = client.get("/api/users", headers=admin).json()
    root_id = next(u["id"] for u in users if u["username"] == "root")
    root2_id = next(u["id"] for u in users if u["username"] == "root2")

    # 两个启用 admin：root2 会话删除 root 成功
    deleted = client.delete(f"/api/users/{root_id}", headers=admin2)
    assert deleted.status_code == 204

    # 现在 root2 是最后一个 admin，降权自己被拒
    demoted = client.patch(f"/api/users/{root2_id}", json={"role": "viewer"}, headers=admin2)
    assert demoted.status_code == 400


# --------------------------------------------------------------------------- query token


def _mk_task_and_batch(db, name):
    ds = DataSource(name=name, kind="file", conn_json={"path": "x"})
    db.add(ds)
    db.commit()
    package = TaskPackage(
        name=f"p-{name}", version="1.0.0", type="crawler", file_uri="local:p.zip",
        checksum="c" * 64, manifest={}, entry="main:T", status="approved",
        created_at=utcnow(),
    )
    db.add(package)
    db.commit()
    task = Task(
        name=name, package_id=package.id, params={}, data_source_id=ds.id,
        target_table=f"{name}_t", retry_policy={}, split_strategy={},
    )
    db.add(task)
    db.commit()
    batch = Batch(
        task_id=task.id, status="running", params_snapshot={}, input_spec={},
        total_shards=0, split_info={}, created_at=utcnow(),
    )
    db.add(batch)
    db.commit()
    return batch


import httpx  # noqa: E402


def _fake_request(method: str, path: str, token: str | None):
    """构造仅含 method/path/query 的最小 Request，用于单元测试 _extract_query_token。"""
    from starlette.requests import Request as StarletteRequest

    scope = {
        "type": "http",
        "method": method,
        "path": path,
        "headers": [],
        "query_string": f"token={token}".encode() if token else b"",
    }
    return StarletteRequest(scope)


def test_extract_query_token_get_batches_events_only():
    from app.main import _extract_query_token

    # GET /api/batches/1/events：允许
    req = _fake_request("GET", "/api/batches/1/events", "tok123")
    assert _extract_query_token(req) == "tok123"

    # 其他路径：拒绝
    assert _extract_query_token(_fake_request("GET", "/api/tasks", "tok123")) is None
    assert _extract_query_token(_fake_request("GET", "/api/batches/1", "tok123")) is None
    assert _extract_query_token(_fake_request("GET", "/api/batches/abc/events", "tok")) is None
    # 前缀相似但不是 /events 结尾
    assert _extract_query_token(_fake_request("GET", "/api/batches/1/events/x", "tok")) is None
    assert _extract_query_token(_fake_request("GET", "/api/batches/1/event", "tok")) is None
    # 非 GET：拒绝
    assert _extract_query_token(_fake_request("POST", "/api/batches/1/events", "tok")) is None
    assert _extract_query_token(_fake_request("DELETE", "/api/batches/1/events", "tok")) is None
    assert _extract_query_token(_fake_request("HEAD", "/api/batches/1/events", "tok")) is None
    # 无 token
    assert _extract_query_token(_fake_request("GET", "/api/batches/1/events", None)) is None


def test_query_token_denied_on_non_sse_paths(client, db_session, monkeypatch):
    """401 拒绝路径（不产生流式响应，可安全用 TestClient）。"""
    monkeypatch.setattr(settings, "rbac_enabled", True)
    _add_user(db_session, "root", "root123", "admin")
    token = _login(client, "root", "root123")

    # 其他路径用 query token 拒绝（无 header）
    denied = client.get(f"/api/tasks?token={token}")
    assert denied.status_code == 401

    # POST 不允许 query token
    post = client.post(f"/api/batches/1/events?token={token}")
    assert post.status_code == 401

    # /batches/{id} 本身不允许 query token
    detail = client.get(f"/api/batches/1?token={token}")
    assert detail.status_code == 401

    # 错误 query token 在 SSE 路径也被拒
    bad = client.get("/api/batches/1/events?token=wrong-token")
    assert bad.status_code == 401

    # header 方式正常
    assert client.get("/api/tasks", headers=_headers(token)).status_code == 200


def test_rbac_uid_username_mismatch_rejected(client, db_session, monkeypatch):
    """伪造 uid + 别的 username：令牌无效；uid 正确但 username 漂移也无效。"""
    monkeypatch.setattr(settings, "rbac_enabled", True)
    _add_user(db_session, "real", "real123", "admin")
    _add_user(db_session, "other", "other123", "viewer")

    # uid 不存在
    token, _ = create_user_token("other", "admin", 999)
    assert client.get("/api/tasks", headers=_headers(token)).status_code == 401

    # uid 指向真实用户但 username 漂移
    real = db_session.query(User).filter_by(username="real").one()
    token2, _ = create_user_token("other", "admin", real.id)
    assert client.get("/api/tasks", headers=_headers(token2)).status_code == 401

    # 正常 uid+username 通过
    token3, _ = create_user_token("real", "admin", real.id)
    assert client.get("/api/tasks", headers=_headers(token3)).status_code == 200


# --------------------------------------------------------------------------- 导出下载


def test_export_download_exact_match_rejects_suffix(client, db_session, tmp_path):
    ds = DataSource(name="exp-ds", kind="file", conn_json={"path": str(tmp_path / "exp")})
    db_session.add(ds)
    db_session.commit()
    package = TaskPackage(
        name="p-exp", version="1.0.0", type="crawler", file_uri="local:p.zip",
        checksum="e" * 64, manifest={}, entry="main:T", status="approved",
        created_at=utcnow(),
    )
    db_session.add(package)
    db_session.commit()
    task = Task(
        name="exp", package_id=package.id, params={}, data_source_id=ds.id,
        target_table="exp_t", retry_policy={}, split_strategy={},
    )
    db_session.add(task)
    db_session.commit()
    batch = Batch(
        task_id=task.id, status="success", params_snapshot={}, input_spec={},
        total_shards=0, split_info={}, created_at=utcnow(),
    )
    db_session.add(batch)
    db_session.commit()

    from pathlib import Path as _Path

    from app.storage import get_storage_dep

    storage_obj = client.app.dependency_overrides[get_storage_dep]()
    key = "exports/batch-1.csv"
    import tempfile as _tf

    with _tf.NamedTemporaryFile("w", suffix=".csv", delete=False, encoding="utf-8") as fh:
        fh.write("a,b\n1,2\n")
        temp = fh.name
    storage_obj.save_file(_Path(temp), key)
    _Path(temp).unlink(missing_ok=True)

    job = ExportJob(
        batch_id=batch.id, format="csv", status="success", rows=1,
        file_uri=storage_obj.uri(key), created_at=utcnow(),
    )
    db_session.add(job)
    db_session.commit()

    # 精确匹配通过
    ok = client.get("/api/exports/download", params={"key": key})
    assert ok.status_code == 200, ok.text

    # 后缀攻击：exports/batch-1.csv.abc 不对应任何 job，拒绝
    smuggled = client.get("/api/exports/download", params={"key": "exports/batch-1.csv.abc"})
    assert smuggled.status_code == 404

    # 控制字符拒绝
    evil = client.get("/api/exports/download", params={"key": "exports/ba\x00tch-1.csv"})
    assert evil.status_code == 400

    # 不存在的 key 拒绝
    missing = client.get("/api/exports/download", params={"key": "exports/nope.csv"})
    assert missing.status_code == 404


# --------------------------------------------------------------------------- finish log 截断


def test_finish_accepts_huge_log(client, tmp_path):
    """超长 log_text 不再 422，截断保留尾部后正常上报。"""
    from .test_reliability import _claim, _run, _task, _worker

    task = _task(client, tmp_path, name="log-task", table="log_items")
    batch = _run(client, task["id"])
    worker_id = _worker(client)
    shard = _claim(client, worker_id)
    huge = "x" * 2_500_000 + "TAIL"
    response = client.post(
        f"/api/workers/shards/{shard['shard_id']}/finish",
        json={
            "worker_id": worker_id,
            "status": "success",
            "records": 1,
            "checkpoint": {},
            "log_text": huge,
        },
    )
    assert response.status_code == 200, response.text
    assert response.json()["ok"] is True

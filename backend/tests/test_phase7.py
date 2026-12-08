import json

import pytest

from collector_core.sinks import ClickHouseSink, MongoSink, create_sink

from .helpers import build_zip, upload


def test_metrics_endpoint(client, tmp_path):
    response = client.get("/metrics")
    assert response.status_code == 200
    body = response.text
    assert "collector_batches" in body
    assert "collector_shards" in body
    assert "collector_workers" in body
    assert "collector_records_total" in body


def test_auth_token_required(client, tmp_path, monkeypatch):
    from app.config import settings

    monkeypatch.setattr(settings, "auth_token", "secret-token")
    denied = client.get("/api/tasks")
    assert denied.status_code == 401

    allowed = client.get("/api/tasks", headers={"X-API-Token": "secret-token"})
    assert allowed.status_code == 200

    bearer = client.get("/api/tasks", headers={"Authorization": "Bearer secret-token"})
    assert bearer.status_code == 200

    monkeypatch.setattr(settings, "auth_token", "")
    assert client.get("/api/tasks").status_code == 200


def test_batch_failure_creates_notification(client, tmp_path, db_session):
    response = client.post(
        "/api/datasources",
        json={"name": "p7-ds", "kind": "file", "conn": {"path": str(tmp_path / "p7")}, "skip_test": True},
    )
    datasource = response.json()
    package = upload(client, build_zip(tmp_path)).json()
    task = client.post(
        "/api/tasks",
        json={
            "name": "p7-fail",
            "package_id": package["id"],
            "params": {"keyword": "x"},
            "data_source_id": datasource["id"],
            "target_table": "p7_items",
            "retry_policy": {"max_attempts": 1, "backoff": "fixed", "base_s": 1, "max_s": 5},
        },
    ).json()

    batch = client.post(f"/api/tasks/{task['id']}/run").json()
    worker_id = client.post(
        "/api/workers/register", json={"hostname": "h", "platform": "t", "tags": [], "slots": 1}
    ).json()["id"]
    job = client.post("/api/workers/claim", json={"worker_id": worker_id, "tags": [], "slots": 1}).json()["shards"][0]
    client.post(
        f"/api/workers/shards/{job['shard_id']}/finish",
        json={
            "worker_id": worker_id,
            "status": "failed",
            "records": 0,
            "error_type": "fatal",
            "error_message": "参数错误演示",
            "checkpoint": {},
        },
    )

    notifications = client.get("/api/notifications").json()
    assert notifications, "应当生成告警记录"
    top = notifications[0]
    assert top["kind"] == "batch_failed"
    assert top["level"] == "error"
    assert top["batch_id"] == batch["id"]
    assert "参数错误演示" in top["message"]

    tested = client.post("/api/notifications/test")
    assert tested.status_code == 200
    assert tested.json()["kind"] == "test"


def test_create_sink_unknown_kind(tmp_path):
    with pytest.raises(Exception):
        create_sink({"kind": "oracle", "url": "x", "table": "t"})


def test_clickhouse_sink_generates_ddl(tmp_path, monkeypatch):
    statements = []

    class FakeResponse:
        def __init__(self, text=""):
            self.status_code = 200
            self.text = text

    sink = ClickHouseSink("http://127.0.0.1:8123", "items", primary_key=["item_id"], write_mode="upsert")

    def fake_query(self, sql, *, data=None):
        statements.append(sql)
        if sql.startswith("DESCRIBE"):
            return "\n".join(f"{name}\t{ctype}" for name, ctype in sink.columns.items())
        return ""

    monkeypatch.setattr(ClickHouseSink, "_query", fake_query)

    from collector_core.schema import infer_schema

    schema = infer_schema([{"item_id": 1, "name": "a", "price": 1.5}], primary_key=["item_id"])
    sink.ensure_schema(schema)
    sink.write([{"item_id": 1, "name": "b", "extra": "new"}], schema)

    ddl = statements[0]
    assert "CREATE TABLE IF NOT EXISTS `items`" in ddl
    assert "ReplacingMergeTree" in ddl
    assert any("ADD COLUMN `extra`" in sql for sql in statements)
    insert = next(sql for sql in statements if sql.startswith("INSERT"))
    assert "JSONEachRow" in insert


def test_mongo_sink_requires_pymongo(tmp_path, monkeypatch):
    import builtins

    real_import = builtins.__import__

    def fake_import(name, *args, **kwargs):
        if name == "pymongo":
            raise ImportError("pymongo missing")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", fake_import)
    with pytest.raises(Exception, match="pymongo"):
        MongoSink("mongodb://127.0.0.1:27017", "items")


def test_datasource_kinds_extended(client, tmp_path):
    response = client.post("/api/datasources", json={"name": "bad-kind", "kind": "oracle", "conn": {}})
    assert response.status_code == 400
    kinds_text = response.text
    assert "clickhouse" in kinds_text
    assert "mongodb" in kinds_text


def test_webhook_delivery(db_session, monkeypatch):
    from app.config import settings
    from app.services import alerts

    calls = []

    class FakeResponse:
        ok = True
        status_code = 200
        text = ""

    def fake_post(url, json, timeout):
        calls.append({"url": url, "json": json, "timeout": timeout})
        return FakeResponse()

    monkeypatch.setattr(settings, "alert_webhook_url", "http://hook.local/collector")
    monkeypatch.setattr(alerts.requests, "post", fake_post)

    notification = alerts.notify(
        db_session,
        level="error",
        kind="batch_failed",
        title="测试",
        message="Webhook 内容",
        batch_id=None,
    )
    assert notification.delivered is True
    assert notification.channel == "webhook"
    assert calls and calls[0]["url"] == "http://hook.local/collector"
    assert calls[0]["json"]["kind"] == "batch_failed"
    assert calls[0]["json"]["message"] == "Webhook 内容"

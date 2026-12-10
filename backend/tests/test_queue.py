import time

from app.config import settings
from app.services import ready_queue

from .helpers import build_zip, upload


class FakeRedis:
    def __init__(self):
        self.items: list[str] = []

    def ping(self):
        return True

    def rpush(self, key, *values):
        self.items.extend(values)
        return len(self.items)

    def lpop(self, key, count):
        popped, self.items = self.items[:count], self.items[count:]
        return popped


def _use_fake_redis(monkeypatch):
    fake = FakeRedis()
    ready_queue.reset_client()
    monkeypatch.setattr(settings, "redis_url", "redis://fake:6379/0")
    monkeypatch.setattr(ready_queue, "_client", fake)
    monkeypatch.setattr(ready_queue, "_failed", False)
    return fake


def test_enqueue_and_pop(monkeypatch):
    fake = _use_fake_redis(monkeypatch)
    ready_queue.enqueue_shards([11, 12, 13])
    assert ready_queue.pop_shards(2) == [11, 12]
    assert ready_queue.pop_shards(5) == [13]
    assert fake.items == []
    ready_queue.reset_client()


def test_fallback_without_redis(monkeypatch):
    ready_queue.reset_client()
    monkeypatch.setattr(settings, "redis_url", "")
    ready_queue.enqueue_shards([1])
    assert ready_queue.pop_shards(10) == []


def test_split_enqueues_shards(client, tmp_path, monkeypatch):
    fake = _use_fake_redis(monkeypatch)

    datasource = client.post(
        "/api/datasources",
        json={"name": "queue-files", "kind": "file", "conn": {"path": str(tmp_path / "q")}, "skip_test": True},
    ).json()
    package = upload(client, build_zip(tmp_path)).json()
    task = client.post(
        "/api/tasks",
        json={
            "name": "queue-task",
            "package_id": package["id"],
            "params": {"keyword": "x"},
            "data_source_id": datasource["id"],
            "target_table": "queue_items",
        },
    ).json()
    response = client.post(f"/api/tasks/{task['id']}/run")
    assert response.status_code == 201
    batch = client.get(f"/api/batches/{response.json()['id']}").json()
    assert batch["status"] == "running"

    deadline = time.time() + 5
    while time.time() < deadline and not fake.items:
        time.sleep(0.1)
    assert fake.items, "拆分完成后分片应进入 Redis 就绪队列"
    ready_queue.reset_client()
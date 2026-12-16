"""execution / ready_queue / workflow / splitting 的 Batch A 回归。"""

from __future__ import annotations

from app.config import settings
from app.models import (
    Batch,
    DataSource,
    Dataset,
    Shard,
    Task,
    TaskPackage,
    Workflow,
    WorkflowRun,
    utcnow,
)
from app.services import ready_queue
from app.services.execution import _upsert_dataset
from app.services.workflow import retry_failed_nodes


# --------------------------------------------------------------------------- _upsert_dataset savepoint


TEST_MANIFEST = {
    "name": "test_pkg",
    "version": "1.0.0",
    "type": "crawler",
    "entry": "main:Task",
    "params": [],
    "output": {"primary_key": ["x"]},
}


def _mk_task(db, *, name="t", table="upsert_tbl", manifest=None):
    ds = DataSource(name=name, kind="file", conn_json={"path": "/tmp/x"})
    db.add(ds)
    db.commit()
    package = TaskPackage(
        name=f"p-{name}", version="1.0.0", type="crawler", file_uri="local:pkg.zip",
        checksum="a" * 64, manifest=manifest or TEST_MANIFEST,
        entry="main:Task", status="approved", created_at=utcnow(),
    )
    db.add(package)
    db.commit()
    task = Task(
        name=name, package_id=package.id, params={}, data_source_id=ds.id,
        target_table=table, retry_policy={}, split_strategy={},
    )
    db.add(task)
    db.commit()
    return task


def test_upsert_dataset_savepoint_conflict_recovery(db_session):
    """并发插入同一数据集：savepoint 回滚后应改为更新已有行，不污染外部事务。"""
    task = _mk_task(db_session, name="us", table="upsert4tbl")

    # 用原生 SQL 插入一行同键数据集并提交，模拟"另一个会话已先插入"
    from sqlalchemy import text

    db_session.execute(
        text(
            "INSERT INTO dataset (data_source_id, task_id, table_name, schema, "
            "schema_version, record_count, created_at, updated_at) "
            "VALUES (:ds, :tid, 'upsert4tbl', '{}', 1, 5, :ts, :ts)"
        ),
        {"ds": task.data_source_id, "tid": task.id, "ts": utcnow()},
    )
    db_session.commit()

    schema_def = {"columns": [{"name": "a"}, {"name": "b"}]}
    shard = Shard(batch_id=1)
    db_session.add(shard)
    db_session.flush()

    # 清空缓存模拟新视角：session 不知道那行已存在 → insert → flush 撞唯一约束
    db_session.expire_all()
    try:
        _upsert_dataset(db_session, shard, task, schema_def, 3)
        db_session.commit()
    except Exception as exc:  # noqa: BLE001
        raise AssertionError(f"冲突应被 _upsert_dataset 内部消化，不应抛出：{exc}") from exc

    rows = (
        db_session.query(Dataset)
        .filter(Dataset.data_source_id == task.data_source_id, Dataset.table_name == "upsert4tbl")
        .all()
    )
    assert len(rows) == 1
    row = rows[0]
    assert row.schema_version == 2
    assert row.record_count == 8  # 5 + 3
    assert {c["name"] for c in row.schema_def["columns"]} == {"a", "b"}


def test_upsert_dataset_creates_new_row(db_session):
    task = _mk_task(db_session, name="us2", table="fresh_tbl")
    shard = Shard(batch_id=1)
    db_session.add(shard)
    db_session.flush()

    _upsert_dataset(db_session, shard, task, {"columns": [{"name": "x"}]}, 7)
    db_session.commit()

    row = (
        db_session.query(Dataset)
        .filter(Dataset.data_source_id == task.data_source_id, Dataset.table_name == "fresh_tbl")
        .one()
    )
    assert row.record_count == 7
    assert row.schema_version == 1


# --------------------------------------------------------------------------- ready_queue


def test_ready_queue_mark_failed_resets_client(monkeypatch):
    ready_queue.reset_client()
    assert ready_queue.get_redis() is None  # 未配置 redis_url

    monkeypatch.setattr(settings, "redis_url", "redis://127.0.0.1:1/0")
    try:
        # 连接失败进入冷却
        assert ready_queue.get_redis() is None
        assert ready_queue._failed is True

        class ExplodingClient:
            def lpop(self, key, count):
                raise ConnectionError("boom")

            def rpush(self, *args):
                raise ConnectionError("boom")

        def inject():
            ready_queue.reset_client()
            ready_queue._client = ExplodingClient()
            ready_queue._failed = False
            ready_queue._failed_at = 0.0

        # pop 失败路径调用 _mark_failed，_client 必须被正确重置为 None
        inject()
        assert ready_queue.pop_shards(5) == []
        assert ready_queue._client is None
        assert ready_queue._failed is True
        assert ready_queue._failed_at > 0

        # enqueue 路径同样验证
        inject()
        ready_queue.enqueue_shards([1, 2, 3])
        assert ready_queue._client is None
        assert ready_queue._failed is True
    finally:
        ready_queue.reset_client()
        monkeypatch.setattr(settings, "redis_url", "")


# --------------------------------------------------------------------------- workflow on_error 方向


def _mk_workflow(db, dag, statuses):
    wf = Workflow(name="wf", dag=dag, enabled=True)
    db.add(wf)
    db.commit()
    run = WorkflowRun(
        workflow_id=wf.id,
        status="failed",
        trigger_kind="manual",
        stats={"nodes": statuses},
        started_at=utcnow(),
        created_at=utcnow(),
    )
    db.add(run)
    db.commit()
    return wf, run


def test_retry_failed_nodes_resets_error_branch_target(db_session, monkeypatch):
    """失败节点 B（依赖 A）重跑：B 重置为 pending；B 的 on_error 目标 RB
    跟随重置；A 的错误分支 RA 不动（A 成功）。"""
    dag = {
        "nodes": [
            {"id": "A", "task_id": 1, "depends_on": [], "on_error": ["RA"]},
            {"id": "B", "task_id": 1, "depends_on": ["A"], "on_error": ["RB"]},
            {"id": "RA", "task_id": 1, "depends_on": []},
            {"id": "RB", "task_id": 1, "depends_on": []},
        ]
    }
    statuses = {
        "A": {"status": "success"},
        "B": {"status": "failed", "error": "x"},
        "RA": {"status": "skipped", "gated": True},
        "RB": {"status": "skipped", "gated": True},
    }
    wf, run = _mk_workflow(db_session, dag, statuses)

    # 阻断 dispatch 侧效果（不创建批次）
    monkeypatch.setattr(
        "app.services.workflow._dispatch_ready",
        lambda db, run, storage, session_factory: None,
    )

    result = retry_failed_nodes(db_session, run)
    states = result.stats["nodes"]
    assert states["B"]["status"] == "pending"
    assert states["RB"]["status"] == "pending"
    assert states["RA"]["status"] == "skipped"
    assert states["A"]["status"] == "success"


def test_retry_failed_nodes_does_not_reset_unrelated_error_branch(db_session, monkeypatch):
    """SRC 的 on_error 指向 HANDLER：SRC 成功、只有 F 失败 → F 的错误分支目标
    HANDLER 重置为 pending，而 SRC 不受影响。"""
    dag = {
        "nodes": [
            {"id": "SRC", "task_id": 1, "depends_on": [], "on_error": ["HANDLER"]},
            {"id": "F", "task_id": 1, "depends_on": []},
            {"id": "HANDLER", "task_id": 1, "depends_on": []},
        ]
    }
    statuses = {
        "SRC": {"status": "success"},
        "F": {"status": "failed", "error": "x"},
        "HANDLER": {"status": "skipped", "gated": True},
    }
    wf, run = _mk_workflow(db_session, dag, statuses)

    monkeypatch.setattr(
        "app.services.workflow._dispatch_ready",
        lambda db, run, storage, session_factory: None,
    )

    result = retry_failed_nodes(db_session, run)
    states = result.stats["nodes"]
    assert states["F"]["status"] == "pending"
    # HANDLER 不是 F 的错误分支（F 没有 on_error），F 失败不影响它
    assert states["HANDLER"]["status"] == "skipped"
    assert states["SRC"]["status"] == "success"


def test_retry_failed_nodes_resets_downstream_via_error_sources(db_session, monkeypatch):
    """错误分支重置后级联：HANDLER 由 F 触发且被重置，其下游 D 也跟随。"""
    dag = {
        "nodes": [
            {"id": "F", "task_id": 1, "depends_on": [], "on_error": ["H"]},
            {"id": "H", "task_id": 1, "depends_on": []},
            {"id": "D", "task_id": 1, "depends_on": ["H"]},
        ]
    }
    statuses = {
        "F": {"status": "failed", "error": "x"},
        "H": {"status": "skipped", "gated": True},
        "D": {"status": "skipped"},
    }
    wf, run = _mk_workflow(db_session, dag, statuses)

    monkeypatch.setattr(
        "app.services.workflow._dispatch_ready",
        lambda db, run, storage, session_factory: None,
    )

    result = retry_failed_nodes(db_session, run)
    states = result.stats["nodes"]
    assert states["F"]["status"] == "pending"
    assert states["H"]["status"] == "pending"
    assert states["D"]["status"] == "pending"  # 级联：H 重置 → D 依赖 H


# --------------------------------------------------------------------------- splitting 原子条件更新


def test_split_batch_task_cancelled_batch_skips_materialize(db_session, monkeypatch, tmp_path):
    """拆分期间批次被取消：条件更新 rowcount=0，直接放弃不落库。"""
    from app.services import splitting

    task = _mk_task(db_session, name="sp", table="split_tbl")
    batch = Batch(
        task_id=task.id, status="splitting", params_snapshot={}, input_spec={},
        total_shards=0, split_info={}, created_at=utcnow(),
    )
    db_session.add(batch)
    db_session.commit()

    called = {"materialize": False, "plan": False}
    real_materialize = splitting._materialize

    def spy_materialize(db, b, result, manifest, strategy):
        called["materialize"] = True
        return real_materialize(db, b, result, manifest, strategy)

    monkeypatch.setattr(splitting, "_materialize", spy_materialize)

    # 把批次改为 cancelled，模拟拆分进行中被取消
    batch.status = "cancelled"
    db_session.commit()

    class FakeStorage:
        def open(self, key):
            raise RuntimeError("不应打开包")

    splitting.split_batch_task(batch.id, FakeStorage(), lambda: db_session)
    assert called["materialize"] is False
    db_session.expire_all()
    refreshed = db_session.get(Batch, batch.id)
    assert refreshed.status == "cancelled"
    assert db_session.query(Shard).filter_by(batch_id=batch.id).count() == 0


def test_split_batch_task_running_after_split(db_session, monkeypatch, tmp_path):
    """正常拆分：批次从 splitting 原子变为 running，分片落库并入队。"""
    from app.services import splitting

    task = _mk_task(db_session, name="sp2", table="split2_tbl")
    batch = Batch(
        task_id=task.id, status="splitting", params_snapshot={}, input_spec={},
        total_shards=0, split_info={}, created_at=utcnow(),
    )
    db_session.add(batch)
    db_session.commit()

    enqueued = []
    monkeypatch.setattr(splitting, "enqueue_shards", lambda ids: enqueued.extend(ids))
    monkeypatch.setattr(splitting, "_run_plan", lambda *a, **k: splitting.SplitResult(
        plans=[splitting.ShardPlan(condition={})], mode="none"
    ))
    monkeypatch.setattr(splitting, "publish_batch_status", lambda *a, **k: None)
    monkeypatch.setattr(
        "app.services.alerts.notify_truncated", lambda *a, **k: None
    )

    class FakeStorage:
        def open(self, key):
            raise RuntimeError("不应打开包")

    splitting.split_batch_task(batch.id, FakeStorage(), lambda: db_session)

    db_session.expire_all()
    refreshed = db_session.get(Batch, batch.id)
    assert refreshed.status == "running"
    assert refreshed.total_shards == 1
    assert len(enqueued) == 1


def test_claim_shards_requeue_only_valid_ids(db_session, monkeypatch, tmp_path):
    """claim 后未领取的分片仅重推有效候选；队列里的无效 ID（已终态分片）不回队。"""
    from app.services.execution import claim_shards
    from app.services import ready_queue

    ready_queue.reset_client()  # 强制走 DB 轮询，构造 queued_ids 为空的场景

    task = _mk_task(db_session, name="cl", table="claim_tbl")
    batch = Batch(
        task_id=task.id, status="running", params_snapshot={}, input_spec={},
        total_shards=0, split_info={}, created_at=utcnow(),
    )
    db_session.add(batch)
    db_session.commit()

    pending_shard = Shard(batch_id=batch.id, status="pending", condition={})
    done_shard = Shard(batch_id=batch.id, status="success", condition={}, record_count=5)
    db_session.add_all([pending_shard, done_shard])
    db_session.commit()

    requeued = []
    monkeypatch.setattr(
        "app.services.execution.enqueue_shards", lambda ids: requeued.extend(ids)
    )

    from app.models import Worker

    worker = Worker(id="w-test", hostname="h", platform="t", tags=[], slots=4)
    db_session.add(worker)
    db_session.commit()

    # 队列里塞入两个 ID：一个有效 pending，一个已 success（无效）
    monkeypatch.setattr(
        "app.services.execution.pop_shards", lambda limit: [pending_shard.id, done_shard.id]
    )
    jobs = claim_shards(db_session, worker, 4)
    assert len(jobs) == 1
    # 无效的 done_shard.id 不应回队
    assert done_shard.id not in requeued


def test_split_batch_task_exception_does_not_overwrite_cancelled(db_session, monkeypatch):
    """拆分异常期间批次已被取消：_fail 原子条件更新 rowcount=0，不得覆盖为 failed，也不发告警或推进工作流。"""
    from app.services import splitting

    task = _mk_task(db_session, name="sp-cancel-err", table="split_cancel_err")
    batch = Batch(
        task_id=task.id,
        status="splitting",
        params_snapshot={},
        input_spec={},
        total_shards=0,
        split_info={},
        created_at=utcnow(),
    )
    db_session.add(batch)
    db_session.commit()

    notified = []
    published = []
    monkeypatch.setattr(splitting, "publish_batch_status", lambda *a, **k: published.append(a))
    monkeypatch.setattr("app.services.alerts.notify_batch", lambda *a, **k: notified.append(a))

    def cancel_then_boom(*_args, **_kwargs):
        b = db_session.get(Batch, batch.id)
        b.status = "cancelled"
        db_session.commit()
        raise OSError("disk read failure")

    monkeypatch.setattr(splitting, "_run_plan", cancel_then_boom)

    class FakeStorage:
        def open(self, key):
            raise RuntimeError("不应打开包")

    splitting.split_batch_task(batch.id, FakeStorage(), lambda: db_session)

    db_session.expire_all()
    refreshed = db_session.get(Batch, batch.id)
    assert refreshed.status == "cancelled"
    assert published == []
    assert notified == []


def test_concurrent_admin_demote_keeps_at_least_one_admin(tmp_path):
    """两名启用管理员并发降权（双独立会话 + Barrier 同步）：必有一方被 400 拒绝，至少保留 1 名管理员。"""
    import threading
    from concurrent.futures import ThreadPoolExecutor
    from types import SimpleNamespace

    from fastapi import HTTPException
    from sqlalchemy import create_engine, select
    from sqlalchemy.orm import sessionmaker

    from app.api.auth import update_user
    from app.db import Base
    from app.models import User
    from app.schemas import UserUpdate
    from app.security import hash_password

    db_file = tmp_path / "admin_race.db"
    eng = create_engine(
        f"sqlite:///{db_file.as_posix()}",
        connect_args={"check_same_thread": False},
    )
    Base.metadata.create_all(eng)
    SessionFactory = sessionmaker(bind=eng, autoflush=False, expire_on_commit=False)

    try:
        with SessionFactory() as setup_db:
            a = User(username="adm_a", password_hash=hash_password("secret123"), role="admin", enabled=True)
            b = User(username="adm_b", password_hash=hash_password("secret123"), role="admin", enabled=True)
            setup_db.add_all([a, b])
            setup_db.commit()
            u1, u2 = a.id, b.id

        barrier = threading.Barrier(2)

        def demote(uid: int, actor: str) -> int:
            req = SimpleNamespace(state=SimpleNamespace(actor=actor, role="admin"))
            with SessionFactory() as session:
                barrier.wait()
                try:
                    update_user(uid, UserUpdate(role="operator"), req, session)
                    return 200
                except HTTPException as exc:
                    return exc.status_code

        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(demote, u1, "adm_a")
            f2 = pool.submit(demote, u2, "adm_b")
            codes = sorted([f1.result(), f2.result()])

        assert codes == [200, 400]
        with SessionFactory() as verify_db:
            remaining = verify_db.scalars(
                select(User).where(User.role == "admin", User.enabled.is_(True))
            ).all()
            assert len(remaining) == 1
    finally:
        eng.dispose()


def test_fail_atomic_update_skips_when_already_cancelled(db_session, monkeypatch):
    """直接调用 _fail() 且批次已被并发取消：原子 UPDATE rowcount=0，直接回滚且不发 SSE/告警。"""
    from sqlalchemy import update as sa_update
    from app.services import splitting

    task = _mk_task(db_session, name="sp-fail-atomic", table="split_fail_atomic")
    batch = Batch(
        task_id=task.id,
        status="splitting",
        params_snapshot={},
        input_spec={},
        total_shards=0,
        split_info={},
        created_at=utcnow(),
    )
    db_session.add(batch)
    db_session.commit()

    # 绕过 ORM 会话同步，模拟外部事务把 DB 中的 status 改为 cancelled 而内存中仍为旧值 splitting
    db_session.execute(
        sa_update(Batch)
        .where(Batch.id == batch.id)
        .values(status="cancelled")
        .execution_options(synchronize_session=False)
    )
    db_session.commit()
    assert batch.status == "splitting"
    published = []
    notified = []
    monkeypatch.setattr(splitting, "publish_batch_status", lambda *a, **k: published.append(a))
    monkeypatch.setattr("app.services.alerts.notify_batch", lambda *a, **k: notified.append(a))

    splitting._fail(db_session, batch, "boom")
    db_session.expire_all()
    assert db_session.get(Batch, batch.id).status == "cancelled"
    assert published == []
    assert notified == []


def test_load_user_and_active_admins_uses_for_update_on_postgres():
    """验证在非 SQLite 方言下，删除/更新读取目标用户与启用管理员使用单次 ORDER BY id FOR UPDATE 锁定。"""
    from types import SimpleNamespace
    from sqlalchemy.dialects import postgresql

    from app.api.auth import _load_user_and_active_admins

    captured = []

    class FakeSession:
        bind = SimpleNamespace(dialect=postgresql.dialect())

        def scalars(self, stmt):
            captured.append(str(stmt.compile(dialect=postgresql.dialect())))
            return SimpleNamespace(all=lambda: [])

    _load_user_and_active_admins(FakeSession(), 42)
    assert len(captured) == 1
    sql = captured[0]
    assert "FOR UPDATE" in sql
    assert "ORDER BY app_user.id" in sql
    assert "app_user.id = %(id_1)s" in sql
    assert "app_user.role = %(role_1)s" in sql
    assert "app_user.enabled IS true" in sql


def test_sqlite_begin_immediate_blocks_cross_process_admin_race(tmp_path):
    """验证 SQLite 跨进程/双独立连接（绕过进程内锁）时，BEGIN IMMEDIATE 在读取前即持有写锁，阻止第二连接并发读取旧态。"""
    import pytest
    from sqlalchemy import create_engine, event
    from sqlalchemy.exc import OperationalError
    from sqlalchemy.orm import sessionmaker

    from app.api.auth import _load_user_and_active_admins
    from app.db import Base
    from app.models import User
    from app.security import hash_password

    db_file = tmp_path / "sqlite_xproc.db"
    eng1 = create_engine(f"sqlite:///{db_file.as_posix()}", connect_args={"check_same_thread": False})
    eng2 = create_engine(f"sqlite:///{db_file.as_posix()}", connect_args={"check_same_thread": False})

    @event.listens_for(eng2, "connect")
    def _short_timeout(dbapi_conn, _):
        cur = dbapi_conn.cursor()
        cur.execute("PRAGMA busy_timeout=100")
        cur.close()

    Base.metadata.create_all(eng1)
    S1 = sessionmaker(bind=eng1, autoflush=False, expire_on_commit=False)
    S2 = sessionmaker(bind=eng2, autoflush=False, expire_on_commit=False)

    try:
        with S1() as setup_db:
            a = User(username="x_a", password_hash=hash_password("secret123"), role="admin", enabled=True)
            b = User(username="x_b", password_hash=hash_password("secret123"), role="admin", enabled=True)
            setup_db.add_all([a, b])
            setup_db.commit()
            u1, u2 = a.id, b.id

        with S1() as s1, S2() as s2:
            # 连接 1 读取并自动通过 BEGIN IMMEDIATE 持有数据库级写锁
            target1, admins1 = _load_user_and_active_admins(s1, u1)
            assert target1 is not None and len(admins1) == 2
            # 此时独立连接 2（模拟另一进程，未走 _ADMIN_MUTATION_LOCK）必须被 SQLite 写锁阻塞
            with pytest.raises(OperationalError):
                _load_user_and_active_admins(s2, u2)
            # 连接 1 降权提交后释放写锁，连接 2 再读取应只看到剩余 1 名启用管理员
            target1.role = "operator"
            s1.commit()
            s2.rollback()
            target2, admins2 = _load_user_and_active_admins(s2, u2)
            assert target2 is not None and len(admins2) == 1 and admins2[0].id == u2
            s2.rollback()
    finally:
        eng1.dispose()
        eng2.dispose()

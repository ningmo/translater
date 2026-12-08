from sqlalchemy import create_engine, select, text

from collector_core.schema import infer_schema
from collector_core.sinks import SQLSink, create_sink


def test_infer_schema_merges_types():
    records = [
        {"a": 1, "b": 1.5, "c": None, "d": {"x": 1}, "e": True},
        {"a": 2, "b": 3, "c": "text", "d": [1]},
    ]
    schema = infer_schema(records, primary_key=["a"])
    types = {column.name: column.type for column in schema.columns}
    assert types["a"] == "bigint"
    assert types["b"] == "double"
    assert types["c"] == "text"
    assert types["d"] == "json"
    assert types["e"] == "bool"
    assert {"_batch_id", "_shard_id", "_crawled_at"} <= set(types)
    assert schema.primary_key == ["a"]
    assert schema.column("a").nullable is False


def test_sql_sink_upsert_and_schema_evolution(tmp_path):
    url = f"sqlite:///{(tmp_path / 'target.db').as_posix()}"
    sink = create_sink(
        {
            "kind": "sqlite",
            "url": url,
            "table": "items",
            "write_mode": "upsert",
            "primary_key": ["item_id"],
            "system_values": {"_batch_id": 1, "_shard_id": 2},
        }
    )
    assert isinstance(sink, SQLSink)

    schema = infer_schema([{"item_id": 1, "name": "a", "price": 1}], primary_key=["item_id"])
    sink.ensure_schema(schema)
    sink.write(
        [
            {"item_id": 1, "name": "a", "price": 1},
            {"item_id": 2, "name": "b", "price": 2},
        ],
        schema,
    )
    # 同主键更新 + 出现新字段（自动加列）
    sink.write([{"item_id": 1, "name": "updated", "price": 1.5, "extra": 9}], schema)
    sink.close()

    engine = create_engine(url)
    with engine.connect() as connection:
        rows = connection.execute(text("select item_id, name, extra, _batch_id from items order by item_id")).all()
    assert len(rows) == 2
    assert rows[0][1] == "updated"
    assert rows[0][2] == 9
    assert rows[0][3] == 1
    assert set(schema.column_names()) >= {"extra"}

    engine2 = create_engine(url)
    with engine2.connect() as connection:
        columns = {row[1] for row in connection.execute(text("pragma table_info(items)"))}
    assert "extra" in columns


def test_file_sink_appends_jsonl(tmp_path):
    sink = create_sink(
        {"kind": "file", "directory": str(tmp_path), "table": "demo", "system_values": {"_batch_id": 7}}
    )
    schema = infer_schema([{"id": 1}], primary_key=["id"])
    sink.ensure_schema(schema)
    sink.write([{"id": 1}, {"id": 2}], schema)
    sink.close()

    lines = (tmp_path / "demo.jsonl").read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 2
    assert '"_batch_id": 7' in lines[0]
    assert (tmp_path / "demo.schema.json").exists()
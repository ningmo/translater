import json
import textwrap

import pytest

from collector_sdk.cli import main as cli_main
from collector_sdk.errors import FatalError
from collector_sdk.runner import load_package, run_crawler

MAIN_PY = textwrap.dedent(
    """
    from collector_sdk import Crawler


    class Tiny(Crawler):
        def count(self, ctx, params):
            return 10

        def run(self, ctx, params, checkpoint):
            start = (checkpoint or {}).get("i", 0)
            for i in range(start, 10):
                yield {"i": i, "tag": params.get("tag", "")}
                ctx.save_checkpoint({"i": i + 1})
    """
)


def make_package(tmp_path, name="tiny_task", entry="task_main:Tiny"):
    pkg = tmp_path / "pkg"
    pkg.mkdir()
    (pkg / "manifest.yaml").write_text(
        textwrap.dedent(
            f"""
            name: {name}
            version: 1.0.0
            type: crawler
            entry: {entry}
            params:
              - name: tag
                type: string
            limits:
              max_results_per_query: 10000
            output:
              primary_key: [i]
            """
        ),
        encoding="utf-8",
    )
    (pkg / "task_main.py").write_text(MAIN_PY, encoding="utf-8")
    return pkg


def test_load_package_and_run(tmp_path):
    pkg = make_package(tmp_path)
    manifest, agent = load_package(pkg)
    saved = []
    records = []
    total = run_crawler(
        agent,
        manifest,
        {"tag": "x"},
        limit=3,
        checkpoint_saver=saved.append,
        on_record=records.append,
    )
    assert total == 3
    assert [r["i"] for r in records] == [0, 1, 2]
    # 达到 --limit 后不再向生成器要下一条，最后一条记录的 checkpoint 尚未写入；
    # 平台靠主键 upsert 保证续跑时不会产生重复数据。
    assert saved[-1] == {"i": 2}


def test_run_resumes_from_checkpoint(tmp_path):
    pkg = make_package(tmp_path)
    manifest, agent = load_package(pkg)
    records = []
    total = run_crawler(
        agent,
        manifest,
        {},
        checkpoint={"i": 8},
        on_record=records.append,
    )
    assert total == 2
    assert [r["i"] for r in records] == [8, 9]


def test_load_package_rejects_wrong_module(tmp_path):
    pkg = make_package(tmp_path, entry="not_exist:Tiny")
    with pytest.raises(FatalError):
        load_package(pkg)


def test_cli_validate_and_pack(tmp_path, capsys):
    pkg = make_package(tmp_path)
    assert cli_main(["validate", str(pkg), "--check-import"]) == 0
    out = capsys.readouterr().out
    assert "tiny_task" in out

    zip_path = tmp_path / "tiny.zip"
    assert cli_main(["pack", str(pkg), "-o", str(zip_path)]) == 0
    assert zip_path.exists()

    manifest, _ = load_package(pkg)
    assert manifest.type == "crawler"


def test_cli_run_writes_jsonl(tmp_path, capsys):
    pkg = make_package(tmp_path)
    out_file = tmp_path / "out.jsonl"
    code = cli_main(
        [
            "run",
            str(pkg),
            "--params",
            json.dumps({"tag": "hello"}),
            "--limit",
            "2",
            "--out",
            str(out_file),
        ]
    )
    assert code == 0
    lines = out_file.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 2
    assert json.loads(lines[0])["tag"] == "hello"
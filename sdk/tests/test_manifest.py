import pytest

from collector_sdk.manifest import ManifestError, parse_manifest


def base_manifest(**overrides):
    data = {
        "name": "demo_task",
        "version": "1.0.0",
        "type": "crawler",
        "entry": "main:DemoTask",
        "params": [
            {"name": "keyword", "type": "string", "required": True},
            {
                "name": "category",
                "type": "enum",
                "multiple": True,
                "options": ["a", "b"],
                "splittable": True,
            },
            {
                "name": "price",
                "type": "range_number",
                "splittable": True,
                "split": {"mode": "bisect", "min": 0, "max": 100},
            },
        ],
        "limits": {"max_results_per_query": 10000},
        "output": {"primary_key": ["id"], "schema": "auto"},
    }
    data.update(overrides)
    return data


def test_parse_valid_manifest():
    m = parse_manifest(base_manifest())
    assert m.name == "demo_task"
    assert m.limits.max_results_per_query == 10000
    assert m.output.primary_key == ["id"]
    assert [p.name for p in m.splittable_params()] == ["category", "price"]
    assert m.param("category").split.mode == "enum_union"


def test_summary_contains_params():
    summary = parse_manifest(base_manifest()).to_summary()
    assert summary["params"][0]["name"] == "keyword"
    assert summary["limits"]["max_results_per_query"] == 10000


@pytest.mark.parametrize(
    "overrides, expected",
    [
        ({"name": "Bad-Name"}, "name"),
        ({"version": "1.0"}, "version"),
        ({"type": "api"}, "type"),
        ({"entry": "main"}, "entry"),
        ({"params": [{"name": "x", "type": "enum"}]}, "options"),
        ({"params": [{"name": "x", "type": "string", "splittable": True}]}, "splittable"),
        ({"params": [{"name": "x", "type": "string"}, {"name": "x", "type": "string"}]}, "重复"),
        ({"limits": {"max_results_per_query": -1}}, "max_results_per_query"),
        ({"unknown_key": 1}, "未知字段"),
    ],
)
def test_invalid_manifest_reports_error(overrides, expected):
    with pytest.raises(ManifestError) as exc:
        parse_manifest(base_manifest(**overrides))
    assert any(expected in e for e in exc.value.errors), exc.value.errors


def test_multiple_only_for_enum():
    with pytest.raises(ManifestError) as exc:
        parse_manifest(
            base_manifest(params=[{"name": "kw", "type": "string", "multiple": True}])
        )
    assert any("multiple" in e for e in exc.value.errors)


def test_split_range_min_less_than_max():
    with pytest.raises(ManifestError) as exc:
        parse_manifest(
            base_manifest(
                params=[
                    {
                        "name": "price",
                        "type": "range_number",
                        "splittable": True,
                        "split": {"mode": "bisect", "min": 10, "max": 1},
                    }
                ]
            )
        )
    assert any("小于" in e for e in exc.value.errors)
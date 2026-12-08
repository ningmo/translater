import textwrap
from datetime import date

import yaml

from collector_sdk.manifest import parse_manifest

from app.services.splitter import plan_split

MANIFEST = textwrap.dedent(
    """
    name: split_demo
    version: 1.0.0
    type: crawler
    entry: main:X
    params:
      - name: category
        type: enum
        multiple: true
        options: [a, b, c]
        splittable: true
      - name: price
        type: range_number
        splittable: true
        split: {mode: bisect, min: 0, max: 100}
    limits:
      max_results_per_query: 1000
    """
)

DATE_MANIFEST = textwrap.dedent(
    """
    name: date_demo
    version: 1.0.0
    type: crawler
    entry: main:X
    params:
      - name: day
        type: range_date
        splittable: true
        split: {mode: bisect, min: 2024-01-01, max: 2024-01-09, min_unit: 1d}
    limits:
      max_results_per_query: 100
    """
)


def _manifest(text: str):
    return parse_manifest(yaml.safe_load(text))


def price_count(condition):
    price = condition.get("price") or {}
    low = price.get("min", 0)
    high = price.get("max", 100)
    return int(3000 * (high - low) / 100)


def test_count_mode_splits_until_under_limit():
    result = plan_split(_manifest(MANIFEST), {}, {"probe": True}, price_count)
    assert result.mode == "count"
    assert result.truncated is False
    assert len(result.plans) == 12
    assert all(plan.estimated is not None and plan.estimated <= 1000 for plan in result.plans)

    # 每个类目下的价格区间应连续覆盖 0~100
    for category in ("a", "b", "c"):
        ranges = sorted(
            (plan.condition["price"]["min"], plan.condition["price"]["max"])
            for plan in result.plans
            if plan.condition.get("category") == [category]
        )
        assert len(ranges) == 4
        assert ranges[0][0] == 0 and ranges[-1][1] == 100
        for (_, high), (low, _) in zip(ranges, ranges[1:]):
            assert high == low


def test_no_count_without_static_keeps_single_shard():
    result = plan_split(_manifest(MANIFEST), {}, {"probe": True, "static": False}, lambda _c: None)
    assert len(result.plans) == 1
    assert result.mode == "none"
    assert result.plans[0].estimated is None


def test_no_count_with_static_splits_enums_only():
    result = plan_split(_manifest(MANIFEST), {}, {"probe": False, "static": True}, lambda _c: None)
    assert result.mode == "static"
    assert len(result.plans) == 3
    assert {tuple(plan.condition["category"]) for plan in result.plans} == {("a",), ("b",), ("c",)}
    # price 没有 step，静态模式不切分连续区间
    assert all("price" not in plan.condition for plan in result.plans)


def test_static_slices_number_ranges_by_step():
    manifest = _manifest(
        textwrap.dedent(
            """
            name: range_demo
            version: 1.0.0
            type: crawler
            entry: main:X
            params:
              - name: price
                type: range_number
                splittable: true
                split: {mode: step, min: 0, max: 100, step: 25}
            limits:
              max_results_per_query: 1000
            """
        )
    )
    result = plan_split(manifest, {}, {"probe": False, "static": True}, lambda _c: None)
    ranges = sorted((p.condition["price"]["min"], p.condition["price"]["max"]) for p in result.plans)
    assert ranges == [(0, 25), (25, 50), (50, 75), (75, 100)]


def test_max_shards_cap_marks_truncated():
    result = plan_split(_manifest(MANIFEST), {}, {"probe": True, "max_shards": 5}, price_count)
    assert result.truncated is True
    assert len(result.plans) == 5
    assert any(plan.truncated for plan in result.plans)


def test_date_range_bisect():
    def day_count(condition):
        value = condition.get("day") or {}
        low = date.fromisoformat(value.get("min", "2024-01-01"))
        high = date.fromisoformat(value.get("max", "2024-01-09"))
        return (high - low).days * 100

    result = plan_split(_manifest(DATE_MANIFEST), {}, {"probe": True}, day_count)
    assert result.mode == "count"
    assert len(result.plans) == 8
    for plan in result.plans:
        low = date.fromisoformat(plan.condition["day"]["min"])
        high = date.fromisoformat(plan.condition["day"]["max"])
        assert (high - low).days == 1
        assert plan.estimated == 100
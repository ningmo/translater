"""条件自动拆分：按可拆分维度递归切分，直到每个分片结果数不超过单查询上限。

两种模式：
- count 模式：调用任务代码的 ``count()`` 估算当前条件的结果数，超过上限才继续拆分。
- static 模式：目标平台无法估算总数时，按用户勾选的多选参数笛卡尔积与区间步长静态拆分（需显式开启）。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Any, Callable

from collector_sdk.manifest import Manifest, ParamSpec

Probe = Callable[[dict[str, Any]], int | None]

DEFAULT_LIMIT = 10000
DEFAULT_MAX_SHARDS = 200
DEFAULT_MAX_DEPTH = 8


@dataclass
class SplitDim:
    name: str
    type: str
    multiple: bool = False
    options: list[Any] = field(default_factory=list)
    minimum: Any = None
    maximum: Any = None
    step: Any = None
    min_unit: str | None = None


@dataclass
class ShardPlan:
    condition: dict[str, Any]
    estimated: int | None = None
    level: int = 0
    truncated: bool = False


@dataclass
class SplitResult:
    plans: list[ShardPlan]
    mode: str = "none"
    truncated: bool = False
    probes: int = 0


def _option_values(options: list[Any] | None) -> list[Any]:
    values: list[Any] = []
    for option in options or []:
        value = option.get("value") if isinstance(option, dict) else option
        if value not in values:
            values.append(value)
    return values


def dims_from_manifest(manifest: Manifest, strategy: dict[str, Any] | None = None) -> list[SplitDim]:
    """按 strategy.dimensions 的优先顺序排列可拆分参数，未列出的按 manifest 顺序排在后面。"""
    strategy = strategy or {}
    specs: dict[str, ParamSpec] = {p.name: p for p in manifest.params if p.splittable}
    requested = [name for name in (strategy.get("dimensions") or []) if name in specs]
    ordered = requested + [name for name in specs if name not in requested]

    dims: list[SplitDim] = []
    for name in ordered:
        spec = specs[name]
        split = spec.split
        dims.append(
            SplitDim(
                name=name,
                type=spec.type,
                multiple=spec.multiple,
                options=_option_values(spec.options),
                minimum=getattr(split, "min", None) if split else None,
                maximum=getattr(split, "max", None) if split else None,
                step=getattr(split, "step", None) if split else None,
                min_unit=getattr(split, "min_unit", None) if split else None,
            )
        )
    return dims


# --------------------------------------------------------------------------- 单维度切分


def _range_value(value: Any, dim: SplitDim) -> tuple[Any, Any, str]:
    if isinstance(value, dict):
        return value.get("min"), value.get("max"), "dict"
    if isinstance(value, (list, tuple)) and len(value) == 2:
        return value[0], value[1], "list"
    return dim.minimum, dim.maximum, "dict"


def _make_range(shape: str, low: Any, high: Any) -> Any:
    return {"min": low, "max": high} if shape == "dict" else [low, high]


def _split_enum(condition: dict[str, Any], dim: SplitDim) -> list[dict[str, Any]] | None:
    value = condition.get(dim.name)
    if isinstance(value, list):
        candidates = value
    elif value is None:
        candidates = dim.options
    else:
        candidates = [value]

    unique: list[Any] = []
    for item in candidates:
        if item not in unique:
            unique.append(item)
    if len(unique) <= 1:
        return None

    children = []
    for item in unique:
        child = dict(condition)
        child[dim.name] = [item] if dim.multiple else item
        children.append(child)
    return children


def _slice_number(condition: dict[str, Any], dim: SplitDim) -> list[dict[str, Any]] | None:
    """静态模式：按 step 切片，避免对连续区间无限二分。

    切片步数超过 50 时，尾部剩余区间并入最后一片并保持连续覆盖，不丢区间。
    """
    if dim.step is None:
        return None
    low, high, shape = _range_value(condition.get(dim.name), dim)
    if low is None or high is None:
        return None
    try:
        low_num, high_num = float(low), float(high)
        step = float(dim.step)
    except (TypeError, ValueError):
        return None
    if step <= 0 or high_num - low_num <= step:
        return None

    children = []
    start = low_num
    # 预估步数，决定是否启用尾部合并
    span = high_num - low_num
    while start < high_num:
        remaining = high_num - start
        if len(children) >= 49 and remaining > step:
            # 最后一片吞下全部剩余区间，保证覆盖完整
            children.append(
                {
                    **condition,
                    dim.name: _make_range(shape, _tidy(start), _tidy(high_num)),
                }
            )
            return children
        end = min(start + step, high_num)
        children.append(
            {
                **condition,
                dim.name: _make_range(shape, _tidy(start), _tidy(end)),
            }
        )
        start = end
    return children if len(children) > 1 else None


def _tidy(value: float) -> Any:
    return int(value) if float(value).is_integer() else round(value, 6)


def _split_number(condition: dict[str, Any], dim: SplitDim) -> list[dict[str, Any]] | None:
    low, high, shape = _range_value(condition.get(dim.name), dim)
    if low is None or high is None:
        return None
    try:
        low_number, high_number = float(low), float(high)
    except (TypeError, ValueError):
        return None
    if high_number <= low_number:
        return None
    if dim.step is not None and high_number - low_number <= float(dim.step):
        return None

    if isinstance(low, int) and isinstance(high, int) and not isinstance(low, bool):
        middle = (low + high) // 2
        if middle <= low or middle >= high:
            return None
    else:
        middle = round((low_number + high_number) / 2, 6)
        if middle <= low_number or middle >= high_number:
            return None

    return [
        {**condition, dim.name: _make_range(shape, low, middle)},
        {**condition, dim.name: _make_range(shape, middle, high)},
    ]


def _to_date(value: Any) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value[:10])
        except ValueError:
            return None
    return None


def parse_duration(text: str | None) -> timedelta:
    text = (text or "1d").strip().lower()
    units = {"d": 86400, "h": 3600, "m": 60, "s": 1}
    try:
        unit = text[-1]
        amount = float(text[:-1] or 1)
    except (ValueError, IndexError):
        return timedelta(days=1)
    return timedelta(seconds=amount * units.get(unit, 86400))


def _split_date(condition: dict[str, Any], dim: SplitDim) -> list[dict[str, Any]] | None:
    low, high, shape = _range_value(condition.get(dim.name), dim)
    low_date, high_date = _to_date(low), _to_date(high)
    if low_date is None or high_date is None or high_date <= low_date:
        return None

    unit = parse_duration(dim.min_unit or "1d")
    if high_date - low_date < unit * 2:
        return None

    middle = low_date + (high_date - low_date) / 2
    if middle <= low_date or middle >= high_date:
        return None

    middle_text = middle.isoformat()
    return [
        {**condition, dim.name: _make_range(shape, low_date.isoformat(), middle_text)},
        {**condition, dim.name: _make_range(shape, middle_text, high_date.isoformat())},
    ]


def split_dim(
    condition: dict[str, Any],
    dim: SplitDim,
    *,
    static: bool = False,
) -> list[dict[str, Any]] | None:
    if dim.type == "enum":
        return _split_enum(condition, dim)
    if dim.type == "range_number":
        return _slice_number(condition, dim) if static else _split_number(condition, dim)
    if dim.type == "range_date":
        return _split_date(condition, dim)
    return None


def choose_split(
    condition: dict[str, Any],
    dims: list[SplitDim],
    *,
    static: bool = False,
) -> list[dict[str, Any]] | None:
    """按优先级选第一个还能继续拆的维度。"""
    for dim in dims:
        children = split_dim(condition, dim, static=static)
        if children and len(children) > 1:
            return children
    return None


# --------------------------------------------------------------------------- 递归拆分


def plan_split(
    manifest: Manifest,
    params: dict[str, Any],
    strategy: dict[str, Any] | None,
    probe: Probe,
    *,
    default_limit: int = DEFAULT_LIMIT,
) -> SplitResult:
    strategy = strategy or {}
    dims = dims_from_manifest(manifest, strategy)
    limit = manifest.limits.max_results_per_query or default_limit
    max_shards = int(strategy.get("max_shards") or DEFAULT_MAX_SHARDS)
    max_depth = int(strategy.get("max_depth") or DEFAULT_MAX_DEPTH)
    use_probe = bool(strategy.get("probe", True))
    use_static = bool(strategy.get("static", False))

    plans: list[ShardPlan] = []
    state = {"mode": "none", "truncated": False, "probes": 0}

    def leaf(condition: dict[str, Any], count: int | None, level: int, truncated: bool = False) -> None:
        plans.append(ShardPlan(dict(condition), count, level, truncated))
        if truncated:
            state["truncated"] = True

    def dfs(condition: dict[str, Any], level: int) -> None:
        if len(plans) >= max_shards:
            # 预算耗尽：不再新增分片（数量保持 <= max_shards），
            # 未展开的分支由运行时触达上限时动态再拆分兜底
            state["truncated"] = True
            return

        count: int | None = None
        if use_probe:
            count = probe(condition)
            state["probes"] += 1
            if count is not None:
                state["mode"] = "count"

        if count is not None and count <= limit:
            leaf(condition, count, level)
            return

        if count is None:
            if not use_static:
                # 无法估算总数且未开启静态拆分：保持单分片，运行时若触达上限再动态拆分
                leaf(condition, None, level)
                return
            state["mode"] = "static"

        if level >= max_depth:
            leaf(condition, count, level, truncated=count is not None and count > limit)
            return

        children = choose_split(condition, dims, static=(count is None and use_static))
        if not children:
            leaf(condition, count, level, truncated=count is not None and count > limit)
            return
        if len(plans) + len(children) > max_shards:
            leaf(condition, count, level, truncated=True)
            return

        for child in children:
            dfs(child, level + 1)

    dfs(dict(params), 0)
    if not plans:
        leaf(dict(params), None, 0)

    return SplitResult(
        plans=plans,
        mode=state["mode"],
        truncated=state["truncated"],
        probes=state["probes"],
    )


def next_split_children(
    manifest: Manifest,
    condition: dict[str, Any],
    strategy: dict[str, Any] | None = None,
) -> list[dict[str, Any]] | None:
    """运行时再拆分：给定当前分片条件，选下一个维度切一刀。"""
    dims = dims_from_manifest(manifest, strategy or {})
    return choose_split(condition, dims)
"""manifest.yaml 的解析与校验。

manifest 是任务包与平台之间的唯一契约：
平台据此生成任务表单、拆分策略、调度路由与写入主键。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any

import re

import yaml

TASK_TYPES = {"crawler", "transform"}
PARAM_TYPES = {"string", "int", "float", "bool", "enum", "range_number", "range_date", "date"}
SPLITTABLE_TYPES = {"enum", "range_number", "range_date"}
SPLIT_MODES = {"enum_union", "bisect", "step"}

_TOP_KEYS = {
    "name",
    "version",
    "type",
    "entry",
    "description",
    "platforms",
    "worker_tags",
    "params",
    "limits",
    "output",
}
_PARAM_KEYS = {
    "name",
    "type",
    "label",
    "required",
    "multiple",
    "default",
    "options",
    "options_provider",
    "splittable",
    "split",
    "help",
}
_SPLIT_KEYS = {"mode", "min", "max", "step", "min_unit"}
_LIMIT_KEYS = {"max_results_per_query", "max_pages", "rate_limit_per_sec"}
_OUTPUT_KEYS = {"primary_key", "schema"}


class ManifestError(ValueError):
    """manifest 校验失败，携带逐条错误信息。"""

    def __init__(self, errors: list[str]):
        self.errors = list(errors)
        super().__init__("manifest 校验失败：\n" + "\n".join(f"  - {e}" for e in self.errors))


def _is_identifier(value: str, *, allow_dots: bool = False) -> bool:
    if not value:
        return False
    parts = value.split(".") if allow_dots else [value]
    return all(part.isidentifier() for part in parts)


def _is_name(value: str) -> bool:
    """蛇形小写名称，2-64 个字符。"""
    if not isinstance(value, str) or not value:
        return False
    if len(value) > 64:
        return False
    if not value[0].isalpha() or not value[0].islower():
        return False
    return all(ch.islower() or ch.isdigit() or ch == "_" for ch in value)


_SEMVER_RE = re.compile(
    r"^(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)"
    r"(?:-(?:[0-9A-Za-z-]+)(?:\.[0-9A-Za-z-]+)*)?"
    r"(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?$"
)


def _is_version(value: str) -> bool:
    """严格 SemVer：主.次.修订[-预发布][+构建]，且不允许 `..` 等畸形段。"""
    if not isinstance(value, str):
        return False
    if not _SEMVER_RE.match(value):
        return False
    if ".." in value:
        return False
    return True


def _is_entry(value: str) -> bool:
    if not isinstance(value, str) or value.count(":") != 1:
        return False
    module, _, attr = value.partition(":")
    return _is_identifier(module, allow_dots=True) and _is_identifier(attr)


@dataclass
class SplitSpec:
    """可拆分参数的切分方式。

    - mode=enum_union：多选参数按每个选项拆成独立条件。
    - mode=bisect：数值/日期区间二分，直到叶子结果数不超上限。
    - mode=step：按固定步长切片（step 或 min_unit）。
    """

    mode: str | None = None
    min: float | None = None
    max: float | None = None
    step: float | None = None
    min_unit: str | None = None

    def to_dict(self) -> dict:
        return {
            "mode": self.mode,
            "min": self.min,
            "max": self.max,
            "step": self.step,
            "min_unit": self.min_unit,
        }


@dataclass
class ParamSpec:
    """一个任务参数：既用于生成表单，也用于拆分维度。"""

    name: str
    type: str
    label: str | None = None
    required: bool = False
    multiple: bool = False
    default: Any = None
    options: list[Any] | None = None
    options_provider: str | None = None
    splittable: bool = False
    split: SplitSpec | None = None
    help: str | None = None

    def to_dict(self) -> dict:
        out: dict[str, Any] = {
            "name": self.name,
            "type": self.type,
            "label": self.label or self.name,
            "required": self.required,
            "multiple": self.multiple,
            "splittable": self.splittable,
        }
        if self.default is not None:
            out["default"] = self.default
        if self.options is not None:
            out["options"] = self.options
        if self.options_provider is not None:
            out["options_provider"] = self.options_provider
        if self.split is not None:
            out["split"] = self.split.to_dict()
        if self.help is not None:
            out["help"] = self.help
        return out


@dataclass
class Limits:
    max_results_per_query: int | None = None
    max_pages: int | None = None
    rate_limit_per_sec: float | None = None

    def to_dict(self) -> dict:
        return {
            "max_results_per_query": self.max_results_per_query,
            "max_pages": self.max_pages,
            "rate_limit_per_sec": self.rate_limit_per_sec,
        }


@dataclass
class OutputSpec:
    primary_key: list[str] = field(default_factory=list)
    schema: Any = "auto"

    def to_dict(self) -> dict:
        return {"primary_key": list(self.primary_key), "schema": self.schema}


@dataclass
class Manifest:
    name: str
    version: str
    type: str
    entry: str
    description: str = ""
    platforms: list[str] = field(default_factory=list)
    worker_tags: list[str] = field(default_factory=list)
    params: list[ParamSpec] = field(default_factory=list)
    limits: Limits = field(default_factory=Limits)
    output: OutputSpec = field(default_factory=OutputSpec)
    raw: dict = field(default_factory=dict)

    def param(self, name: str) -> ParamSpec | None:
        for p in self.params:
            if p.name == name:
                return p
        return None

    def splittable_params(self) -> list[ParamSpec]:
        return [p for p in self.params if p.splittable]

    def to_summary(self) -> dict:
        """给前端/列表接口使用的精简结构。"""
        return {
            "name": self.name,
            "version": self.version,
            "type": self.type,
            "description": self.description,
            "platforms": list(self.platforms),
            "worker_tags": list(self.worker_tags),
            "params": [p.to_dict() for p in self.params],
            "limits": self.limits.to_dict(),
            "output": self.output.to_dict(),
        }


def _parse_split(data: Any, where: str, errors: list[str]) -> SplitSpec | None:
    if data is None:
        return None
    if not isinstance(data, dict):
        errors.append(f"{where} 必须是对象")
        return None
    unknown = set(data) - _SPLIT_KEYS
    if unknown:
        errors.append(f"{where} 存在未知字段：{', '.join(sorted(unknown))}")
    mode = data.get("mode")
    if mode is not None and mode not in SPLIT_MODES:
        errors.append(f"{where}.mode 必须是 {sorted(SPLIT_MODES)} 之一")
    spec = SplitSpec(mode=mode)
    for key in ("min", "max", "step"):
        value = data.get(key)
        if isinstance(value, (date, datetime)):
            if key == "step":
                errors.append(f"{where}.step 必须是数字")
                continue
            # YAML 会把未加引号的日期解析成 date，统一转成 ISO 字符串
            text = value.isoformat()
            setattr(spec, key, text[:10] if not isinstance(value, datetime) else text)
            continue
        if value is not None and not isinstance(value, (int, float)):
            errors.append(f"{where}.{key} 必须是数字或日期")
            continue
        setattr(spec, key, value)
    min_unit = data.get("min_unit")
    if min_unit is not None and not isinstance(min_unit, str):
        errors.append(f"{where}.min_unit 必须是字符串，例如 1d / 1h / 30m")
    else:
        spec.min_unit = min_unit
    if spec.min is not None and spec.max is not None and spec.min >= spec.max:
        errors.append(f"{where}.min 必须小于 max")
    return spec


def _parse_param(data: Any, index: int, errors: list[str]) -> ParamSpec | None:
    where = f"params[{index}]"
    if not isinstance(data, dict):
        errors.append(f"{where} 必须是对象")
        return None

    unknown = set(data) - _PARAM_KEYS
    if unknown:
        errors.append(f"{where} 存在未知字段：{', '.join(sorted(unknown))}")

    name = data.get("name")
    if not _is_name(name):
        errors.append(f"{where}.name 必须是小写字母开头的蛇形名称（2-64 字符）")
        name = name if isinstance(name, str) else f"_invalid_{index}"

    ptype = data.get("type")
    if ptype not in PARAM_TYPES:
        errors.append(f"{where}.type 必须是 {sorted(PARAM_TYPES)} 之一")
        ptype = "string"

    spec = ParamSpec(
        name=name,
        type=ptype,
        label=data.get("label"),
        required=bool(data.get("required", False)),
        multiple=bool(data.get("multiple", False)),
        default=data.get("default"),
        options=data.get("options"),
        options_provider=data.get("options_provider"),
        splittable=bool(data.get("splittable", False)),
        help=data.get("help"),
    )

    if spec.label is not None and not isinstance(spec.label, str):
        errors.append(f"{where}.label 必须是字符串")
        spec.label = None

    if spec.multiple and ptype != "enum":
        errors.append(f"{where}.multiple 只对 enum 类型有效")

    if spec.splittable and ptype not in SPLITTABLE_TYPES:
        errors.append(f"{where}.splittable 只对 {sorted(SPLITTABLE_TYPES)} 类型有效")

    if ptype == "enum":
        has_options = isinstance(spec.options, list) and len(spec.options) > 0
        if not has_options and not spec.options_provider:
            errors.append(f"{where} 为 enum 时必须提供 options 或 options_provider")
        if spec.options is not None and not isinstance(spec.options, list):
            errors.append(f"{where}.options 必须是数组")
            spec.options = None
    elif spec.options is not None:
        errors.append(f"{where}.options 只对 enum 类型有效")

    if spec.options_provider is not None and not _is_identifier(spec.options_provider):
        errors.append(f"{where}.options_provider 必须是任务类上的方法名")

    spec.split = _parse_split(data.get("split"), f"{where}.split", errors)

    if spec.splittable and ptype == "enum" and spec.split is None:
        spec.split = SplitSpec(mode="enum_union")

    return spec


def _parse_limits(data: Any, errors: list[str]) -> Limits:
    limits = Limits()
    if data is None:
        return limits
    if not isinstance(data, dict):
        errors.append("limits 必须是对象")
        return limits
    unknown = set(data) - _LIMIT_KEYS
    if unknown:
        errors.append(f"limits 存在未知字段：{', '.join(sorted(unknown))}")
    for key in _LIMIT_KEYS:
        value = data.get(key)
        if value is None:
            continue
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            errors.append(f"limits.{key} 必须是正数")
            continue
        if value <= 0:
            errors.append(f"limits.{key} 必须是正数")
            continue
        setattr(limits, key, value)
    return limits


def _parse_output(data: Any, errors: list[str]) -> OutputSpec:
    output = OutputSpec()
    if data is None:
        return output
    if not isinstance(data, dict):
        errors.append("output 必须是对象")
        return output
    unknown = set(data) - _OUTPUT_KEYS
    if unknown:
        errors.append(f"output 存在未知字段：{', '.join(sorted(unknown))}")

    pk = data.get("primary_key")
    if pk is not None:
        if isinstance(pk, str):
            pk = [pk]
        if not isinstance(pk, list) or not all(isinstance(x, str) and x for x in pk):
            errors.append("output.primary_key 必须是字段名数组")
        else:
            output.primary_key = pk

    schema = data.get("schema", "auto")
    if schema != "auto" and not isinstance(schema, (dict, list)):
        errors.append("output.schema 只能是 auto 或字段定义（对象/数组）")
    output.schema = schema
    return output


def _parse_string_list(data: Any, where: str, errors: list[str]) -> list[str]:
    if data is None:
        return []
    if not isinstance(data, list) or not all(isinstance(x, str) and x for x in data):
        errors.append(f"{where} 必须是字符串数组")
        return []
    return list(data)


def parse_manifest(data: Any, *, strict: bool = True) -> Manifest:
    """解析并校验 manifest 字典；失败抛 ManifestError（含全部错误）。"""
    if not isinstance(data, dict):
        raise ManifestError(["manifest 必须是 YAML 对象"])

    errors: list[str] = []
    if strict:
        unknown = set(data) - _TOP_KEYS
        if unknown:
            errors.append(f"manifest 存在未知字段：{', '.join(sorted(unknown))}")

    name = data.get("name")
    if not _is_name(name):
        errors.append("name 必须是小写字母开头的蛇形名称（2-64 字符）")

    version = data.get("version")
    if not _is_version(version):
        errors.append("version 必须是语义化版本号，例如 1.0.0")

    task_type = data.get("type")
    if task_type not in TASK_TYPES:
        errors.append(f"type 必须是 {sorted(TASK_TYPES)} 之一")

    entry = data.get("entry")
    if not _is_entry(entry):
        errors.append("entry 必须是 module:Class 形式，例如 main:SearchCrawler")

    description = data.get("description", "")
    if description is None:
        description = ""
    if not isinstance(description, str):
        errors.append("description 必须是字符串")
        description = ""

    platforms = _parse_string_list(data.get("platforms"), "platforms", errors)
    worker_tags = _parse_string_list(data.get("worker_tags"), "worker_tags", errors)

    params_data = data.get("params", [])
    if params_data is None:
        params_data = []
    if not isinstance(params_data, list):
        errors.append("params 必须是数组")
        params_data = []

    params: list[ParamSpec] = []
    seen: set[str] = set()
    for index, item in enumerate(params_data):
        spec = _parse_param(item, index, errors)
        if spec is None:
            continue
        if spec.name in seen:
            errors.append(f"params 中参数名重复：{spec.name}")
        seen.add(spec.name)
        params.append(spec)

    limits = _parse_limits(data.get("limits"), errors)
    output = _parse_output(data.get("output"), errors)

    if errors:
        raise ManifestError(errors)

    return Manifest(
        name=name,
        version=version,
        type=task_type,
        entry=entry,
        description=description,
        platforms=platforms,
        worker_tags=worker_tags,
        params=params,
        limits=limits,
        output=output,
        raw=dict(data),
    )


def load_manifest(path: str | Path) -> Manifest:
    """读取 manifest.yaml 并解析。"""
    path = Path(path)
    if path.is_dir():
        path = path / "manifest.yaml"
    if not path.exists():
        raise ManifestError([f"未找到 manifest 文件：{path}"])
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        raise ManifestError([f"YAML 解析失败：{exc}"]) from exc
    return parse_manifest(data)
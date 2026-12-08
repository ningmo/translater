"""任务相关的校验与序列化。"""

from __future__ import annotations

from typing import Any

from collector_sdk.manifest import ManifestError, parse_manifest

from ..models import Task


def manifest_of(raw: dict[str, Any] | None):
    try:
        return parse_manifest(raw or {}, strict=False)
    except ManifestError:
        return None


def validate_task_params(raw_manifest: dict[str, Any] | None, params: dict[str, Any]) -> list[str]:
    manifest = manifest_of(raw_manifest)
    if manifest is None:
        return []
    if not isinstance(params, dict):
        return ["params 必须是对象"]

    errors: list[str] = []
    for spec in manifest.params:
        value = params.get(spec.name)
        if spec.required and value in (None, "", []):
            errors.append(f"缺少必填参数：{spec.name}")
            continue
        if value is None:
            continue
        if spec.type == "enum" and spec.options:
            allowed = [
                option.get("value") if isinstance(option, dict) else option
                for option in spec.options
            ]
            values = value if spec.multiple and isinstance(value, list) else [value]
            bad = [item for item in values if item not in allowed]
            if bad:
                errors.append(f"参数 {spec.name} 的取值不在允许范围内：{bad}")
        if spec.multiple and not isinstance(value, list):
            errors.append(f"参数 {spec.name} 允许多选，需传数组")
    return errors


def to_task_out(task: Task) -> dict[str, Any]:
    package = task.package
    data_source = task.data_source
    return {
        "id": task.id,
        "name": task.name,
        "description": task.description,
        "group_id": task.group_id,
        "package_id": task.package_id,
        "package_name": package.name if package else None,
        "package_version": package.version if package else None,
        "package_type": package.type if package else None,
        "params": task.params or {},
        "data_source_id": task.data_source_id,
        "data_source_name": data_source.name if data_source else None,
        "target_table": task.target_table,
        "write_mode": task.write_mode,
        "retry_policy": task.retry_policy or {},
        "split_strategy": task.split_strategy or {},
        "timeout_s": task.timeout_s,
        "concurrency": task.concurrency,
        "enabled": task.enabled,
        "created_at": task.created_at,
    }
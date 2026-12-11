"""工作流编排：DAG 校验、节点派发、批次终态推进与失败节点重跑。

数据传递采用「表传递」：上游批次写入目标表，下游 transform 任务按
上游 `_batch_id` 读取记录作为输入。
"""

from __future__ import annotations

import copy
import logging
import re
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from ..models import Batch, Task, Workflow, WorkflowRun, utcnow
from ..storage import Storage
from .execution import cancel_batch, create_batch, pause_batch, resume_batch
from .splitting import split_batch_task

logger = logging.getLogger(__name__)

_WHEN_RE = re.compile(
    r"^\s*([A-Za-z0-9_]+)\.([A-Za-z0-9_]+)\s*(==|!=|>=|<=|>|<)\s*(.+?)\s*$"
)


def _eval_when(expression: str, state_map: dict[str, dict[str, Any]]) -> bool:
    match = _WHEN_RE.match(expression or "")
    if not match:
        raise WorkflowError(f"条件格式错误：{expression}（示例 a.rows > 0）")
    node_id, field, op, raw = match.groups()
    outputs = (state_map.get(node_id) or {}).get("outputs") or {}
    if field not in outputs:
        return False
    left = outputs[field]
    raw = raw.strip()
    if len(raw) >= 2 and raw[0] == raw[-1] and raw[0] in ("'", '"'):
        right: Any = raw[1:-1]
    else:
        try:
            right = float(raw)
        except ValueError:
            right = raw

    if isinstance(left, (int, float)) and isinstance(right, (int, float)):
        left_value, right_value = float(left), float(right)
    else:
        left_value, right_value = str(left), str(right)

    try:
        if op == "==":
            return left_value == right_value
        if op == "!=":
            return left_value != right_value
        if op == ">":
            return left_value > right_value
        if op == ">=":
            return left_value >= right_value
        if op == "<":
            return left_value < right_value
        return left_value <= right_value
    except TypeError:
        return False

TERMINAL_BATCH = {"success", "partial", "failed", "cancelled"}
TERMINAL_NODE = {"success", "partial", "failed", "cancelled", "blocked", "skipped"}
_BATCH_TO_NODE = {
    "success": "success",
    "partial": "partial",
    "failed": "failed",
    "cancelled": "cancelled",
}


class WorkflowError(ValueError):
    pass


# --------------------------------------------------------------------------- DAG


def dag_nodes(dag: dict[str, Any] | None) -> list[dict[str, Any]]:
    return list((dag or {}).get("nodes") or [])


def _node_map(dag: dict[str, Any] | None) -> dict[str, dict[str, Any]]:
    return {node["id"]: node for node in dag_nodes(dag)}


def expand_foreach(dag: dict[str, Any] | None) -> dict[str, Any]:
    """把带 foreach 的节点展开成一节点一项，并在依赖里做映射。

    展开发生在运行开始时，工作流定义本身保持模板形态。
    """
    nodes = dag_nodes(dag)
    expanded: list[dict[str, Any]] = []
    mapping: dict[str, list[str]] = {}

    for node in nodes:
        items = node.get("foreach")
        if isinstance(items, list) and items:
            param = node.get("foreach_param") or "item"
            ids: list[str] = []
            for index, item in enumerate(items):
                child = dict(node)
                child_id = f"{node['id']}#{index + 1}"
                child["id"] = child_id
                child.pop("foreach", None)
                child.pop("foreach_param", None)
                overrides = dict(node.get("params_override") or {})
                overrides[param] = item
                child["params_override"] = overrides
                alias = node.get("alias") or node["id"]
                child["alias"] = f"{alias} · {item}"
                ids.append(child_id)
                expanded.append(child)
            mapping[node["id"]] = ids
        else:
            copy = dict(node)
            copy.pop("foreach", None)
            copy.pop("foreach_param", None)
            expanded.append(copy)
            mapping[node["id"]] = [node["id"]]

    for node in expanded:
        if node.get("depends_on"):
            node["depends_on"] = [
                new_id
                for dep in node["depends_on"]
                for new_id in mapping.get(dep, [dep])
            ]
        if node.get("on_error"):
            node["on_error"] = [
                new_id
                for target in node["on_error"]
                for new_id in mapping.get(target, [target])
            ]

    return {"nodes": expanded}


def validate_dag(db: Session, dag: dict[str, Any] | None) -> list[str]:
    nodes = dag_nodes(dag)
    errors: list[str] = []
    if not nodes:
        return ["工作流至少需要一个节点"]

    ids: list[str] = []
    for node in nodes:
        node_id = node.get("id")
        if not isinstance(node_id, str) or not node_id:
            errors.append("节点 id 不能为空")
            continue
        if node_id in ids:
            errors.append(f"节点 id 重复：{node_id}")
        ids.append(node_id)

    task_ids = [node.get("task_id") for node in nodes if isinstance(node.get("task_id"), int)]
    stmt = select(Task).where(Task.id.in_(task_ids)) if task_ids else select(Task).where(Task.id == -1)
    tasks = {task.id: task for task in db.scalars(stmt).all()}

    known = set(ids)
    for node in nodes:
        node_id = node.get("id") or "?"
        task_id = node.get("task_id")
        if not isinstance(task_id, int):
            errors.append(f"节点 {node_id} 缺少 task_id")
            continue
        task = tasks.get(task_id)
        if task is None:
            errors.append(f"节点 {node_id} 引用的任务 {task_id} 不存在")
            continue
        if not task.enabled:
            errors.append(f"节点 {node_id} 引用的任务已停用")
        if task.data_source_id is None:
            errors.append(f"节点 {node_id} 引用的任务未配置数据源")
        for dep in node.get("depends_on") or []:
            if dep == node_id:
                errors.append(f"节点 {node_id} 不能依赖自己")
            elif dep not in known:
                errors.append(f"节点 {node_id} 依赖了不存在的节点 {dep}")
        for target in node.get("on_error") or []:
            if target == node_id:
                errors.append(f"节点 {node_id} 的错误分支不能指向自己")
            elif target not in known:
                errors.append(f"节点 {node_id} 的错误分支指向了不存在的节点 {target}")
        foreach_items = node.get("foreach")
        if foreach_items is not None:
            if not isinstance(foreach_items, list) or not foreach_items:
                errors.append(f"节点 {node_id} 的 foreach 必须是非空数组")
            elif len(foreach_items) > 100:
                errors.append(f"节点 {node_id} 的 foreach 最多 100 项")
            param = node.get("foreach_param")
            if param and not re.match(r"^[a-zA-Z_][a-zA-Z0-9_]*$", str(param)):
                errors.append(f"节点 {node_id} 的 foreach_param 必须是合法参数名")
        condition = node.get("when")
        if condition:
            match = _WHEN_RE.match(condition)
            if not match:
                errors.append(f"节点 {node_id} 的条件格式错误：{condition}")
            elif match.group(1) not in known:
                errors.append(f"节点 {node_id} 的条件引用了不存在的节点 {match.group(1)}")
            elif match.group(1) == node_id:
                errors.append(f"节点 {node_id} 的条件不能引用自己")

    # 环检测
    if not errors:
        order = _topo_order(nodes)
        if len(order) != len(nodes):
            errors.append("工作流存在循环依赖")

    # transform 节点必须有且仅有一个上游（作为数据输入）
    for node in nodes:
        task = tasks.get(node.get("task_id")) if isinstance(node.get("task_id"), int) else None
        if task is None or task.package is None:
            continue
        deps = node.get("depends_on") or []
        if task.package.type == "transform":
            if len(deps) != 1:
                errors.append(f"转换节点 {node.get('id')} 必须有且仅有一个上游节点")
        elif not deps:
            continue

    return errors


def _topo_order(nodes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    index = {node["id"]: node for node in nodes}
    indegree = {node["id"]: 0 for node in nodes}
    children: dict[str, list[str]] = {node["id"]: [] for node in nodes}
    for node in nodes:
        # 错误分支也是一条有向边：处理节点必须在触发节点之后；同时参与环检测
        edges = list(node.get("depends_on") or []) + list(node.get("on_error") or [])
        for dep in edges:
            if dep in index:
                indegree[node["id"]] += 1
                children[dep].append(node["id"])

    queue = [node for node in nodes if indegree[node["id"]] == 0]
    ordered: list[dict[str, Any]] = []
    while queue:
        current = queue.pop(0)
        ordered.append(current)
        for child in children[current["id"]]:
            indegree[child] -= 1
            if indegree[child] == 0:
                queue.append(index[child])
    return ordered


# --------------------------------------------------------------------------- 运行


def _node_state(run: WorkflowRun) -> dict[str, dict[str, Any]]:
    return copy.deepcopy((run.stats or {}).get("nodes") or {})


def _save_node_state(run: WorkflowRun, states: dict[str, dict[str, Any]]) -> None:
    run.stats = {"nodes": states}


def start_workflow_run(
    db: Session,
    workflow_id: int,
    *,
    trigger_kind: str = "manual",
    storage: Storage | None = None,
    session_factory=None,
) -> WorkflowRun:
    workflow = db.get(Workflow, workflow_id)
    if workflow is None:
        raise WorkflowError(f"工作流 {workflow_id} 不存在")
    if not workflow.enabled:
        raise WorkflowError("工作流已停用")
    errors = validate_dag(db, workflow.dag)
    if errors:
        raise WorkflowError("DAG 校验失败：" + "；".join(errors))

    expanded_dag = expand_foreach(workflow.dag)
    states = {}
    for node in dag_nodes(expanded_dag):
        states[node["id"]] = {
            "task_id": node["task_id"],
            "alias": node.get("alias"),
            "status": "pending",
            "batch_id": None,
            "attempts": 0,
            "records": 0,
            "error": None,
            "outputs": {},
            "started_at": None,
            "finished_at": None,
        }

    run = WorkflowRun(
        workflow_id=workflow.id,
        status="running",
        trigger_kind=trigger_kind,
        stats={"nodes": states},
        started_at=utcnow(),
    )
    db.add(run)
    db.commit()
    db.refresh(run)

    _dispatch_ready(db, run, storage, session_factory)
    return run


def on_batch_terminal(
    db: Session,
    batch_id: int,
    storage: Storage | None = None,
    session_factory=None,
) -> None:
    batch = db.get(Batch, batch_id)
    if batch is None or batch.workflow_run_id is None:
        return
    run = db.get(WorkflowRun, batch.workflow_run_id)
    if run is None or run.status not in ("running", "paused"):
        return

    states = _node_state(run)
    matched = None
    for node_id, state in states.items():
        if state.get("batch_id") == batch.id:
            matched = node_id
            break
    if matched is None:
        return

    state = states[matched]
    state["status"] = _BATCH_TO_NODE.get(batch.status, "failed")
    state["records"] = batch.record_count
    task = db.get(Task, batch.task_id)
    state["outputs"] = {
        "batch_id": batch.id,
        "rows": batch.record_count,
        "table": (task.target_table if task else None),
        "data_source_id": (task.data_source_id if task else None),
    }
    state["finished_at"] = datetime.now().isoformat(timespec="seconds")
    state["error"] = batch.error
    _save_node_state(run, states)
    db.commit()

    _dispatch_ready(db, run, storage, session_factory)


def retry_failed_nodes(
    db: Session,
    run: WorkflowRun,
    *,
    storage: Storage | None = None,
    session_factory=None,
) -> WorkflowRun:
    workflow = db.get(Workflow, run.workflow_id)
    if workflow is None:
        raise WorkflowError("工作流不存在")
    if run.status not in ("failed", "partial", "cancelled"):
        raise WorkflowError(f"当前状态 {run.status} 不能重跑失败节点")

    states = _node_state(run)
    reset = False
    for node in dag_nodes(expand_foreach(workflow.dag)):
        state = states.get(node["id"])
        if state and state.get("status") in ("failed", "cancelled", "blocked"):
            state.update(
                {"status": "pending", "batch_id": None, "error": None, "finished_at": None}
            )
            reset = True
    if not reset:
        raise WorkflowError("没有失败节点可重跑")

    run.status = "running"
    run.error = None
    run.finished_at = None
    _save_node_state(run, states)
    db.commit()

    _dispatch_ready(db, run, storage, session_factory)
    return run


def _dispatch_ready(
    db: Session,
    run: WorkflowRun,
    storage: Storage | None,
    session_factory,
) -> None:
    if run.status != "running":
        return
    workflow = db.get(Workflow, run.workflow_id)
    if workflow is None:
        return
    all_nodes = dag_nodes(expand_foreach(workflow.dag))
    nodes = _topo_order(all_nodes)
    state_map = _node_state(run)
    node_map = _node_map({"nodes": nodes})
    gated = {target for node in all_nodes for target in (node.get("on_error") or [])}
    changed = False

    def trigger_error_branches(node: dict[str, Any]) -> None:
        nonlocal changed
        for target in node.get("on_error") or []:
            state = state_map.get(target)
            if state is not None and state.get("status") == "pending" and not state.get("triggered"):
                state["triggered"] = True
                state["gated"] = False
                changed = True

    # 已失败的节点先把错误分支放出来（on_batch_terminal 之后也走这里）
    for node in all_nodes:
        state = state_map.get(node["id"]) or {}
        if state.get("status") in ("failed", "cancelled"):
            trigger_error_branches(node)

    for _round in range(len(nodes) + 2):
        changed_before = changed
        progressed = False

        for node in nodes:
            state = state_map.get(node["id"])
            if state is None or state.get("status") != "pending":
                continue

            triggered = bool(state.get("triggered"))
            if node["id"] in gated and not triggered:
                state["gated"] = True
                continue

            deps = node.get("depends_on") or []
            dep_states = [state_map.get(dep) or {"status": "pending"} for dep in deps]
            if not triggered:
                if any(dep.get("status") in ("failed", "cancelled", "blocked") for dep in dep_states):
                    state["status"] = "blocked"
                    state["error"] = "上游节点失败"
                    state["finished_at"] = datetime.now().isoformat(timespec="seconds")
                    changed = True
                    progressed = True
                    continue
                if any(dep.get("status") == "skipped" for dep in dep_states):
                    state["status"] = "skipped"
                    state["finished_at"] = datetime.now().isoformat(timespec="seconds")
                    changed = True
                    progressed = True
                    continue
                if not all(dep.get("status") in ("success", "partial") for dep in dep_states):
                    continue
                if node.get("when"):
                    try:
                        condition_ok = _eval_when(node["when"], state_map)
                    except WorkflowError as exc:
                        state["status"] = "failed"
                        state["error"] = str(exc)
                        state["finished_at"] = datetime.now().isoformat(timespec="seconds")
                        trigger_error_branches(node)
                        changed = True
                        progressed = True
                        continue
                    if not condition_ok:
                        state["status"] = "skipped"
                        state["finished_at"] = datetime.now().isoformat(timespec="seconds")
                        changed = True
                        progressed = True
                        continue

            task = db.get(Task, node.get("task_id") or -1)
            if task is None:
                state["status"] = "failed"
                state["error"] = "任务不存在"
                state["finished_at"] = datetime.now().isoformat(timespec="seconds")
                trigger_error_branches(node)
                changed = True
                progressed = True
                continue

            try:
                input_spec = _input_spec(db, node, node_map, state_map)
                params_override = _render_params(node.get("params_override") or {}, state_map)
                batch = create_batch(
                    db,
                    task,
                    trigger_kind="workflow",
                    params_override=params_override or None,
                    workflow_run_id=run.id,
                    input_spec=input_spec,
                )
                state["batch_id"] = batch.id
                state["status"] = "running"
                state["started_at"] = datetime.now().isoformat(timespec="seconds")
                state["finished_at"] = None
                state["attempts"] = int(state.get("attempts") or 0) + 1
                state["error"] = None
                state.pop("records", None)
                changed = True
                progressed = True

                if batch.status == "splitting" and storage is not None and session_factory is not None:
                    split_batch_task(batch.id, storage, session_factory)
            except Exception as exc:  # noqa: BLE001 - 单节点失败不应中断其他分支
                logger.exception("工作流节点 %s 派发失败", node["id"])
                state["status"] = "failed"
                state["error"] = str(exc)
                state["finished_at"] = datetime.now().isoformat(timespec="seconds")
                trigger_error_branches(node)
                changed = True
                progressed = True

        if not progressed and changed == changed_before:
            break

    if changed:
        _save_node_state(run, state_map)
        db.commit()

    _finalize_if_done(db, run)


def _active_batches(db: Session, run_id: int) -> list[Batch]:
    return db.scalars(
        select(Batch).where(
            Batch.workflow_run_id == run_id,
            Batch.status.in_(("pending", "running", "splitting", "paused")),
        )
    ).all()


def pause_run(db: Session, run: WorkflowRun) -> WorkflowRun:
    if run.status != "running":
        raise WorkflowError(f"当前状态 {run.status} 不能暂停")
    run.status = "paused"
    db.commit()
    for batch in _active_batches(db, run.id):
        if batch.status in ("pending", "running"):
            try:
                pause_batch(db, batch)
            except Exception:  # noqa: BLE001 - 单个批次暂停失败不影响整体
                logger.warning("批次 %s 暂停失败", batch.id, exc_info=True)
    return run


def resume_run(
    db: Session,
    run: WorkflowRun,
    storage: Storage | None = None,
    session_factory=None,
) -> WorkflowRun:
    if run.status != "paused":
        raise WorkflowError(f"当前状态 {run.status} 不能恢复")
    run.status = "running"
    run.finished_at = None
    db.commit()
    for batch in _active_batches(db, run.id):
        if batch.status == "paused":
            try:
                resume_batch(db, batch)
            except Exception:  # noqa: BLE001
                logger.warning("批次 %s 恢复失败", batch.id, exc_info=True)
    _dispatch_ready(db, run, storage, session_factory)
    return run


def terminate_run(db: Session, run: WorkflowRun, *, status: str, error: str | None = None) -> WorkflowRun:
    if run.status in ("success", "partial", "failed", "cancelled"):
        raise WorkflowError(f"运行已结束（{run.status}）")
    now = datetime.now()
    run.status = status
    run.error = error
    run.finished_at = utcnow()

    states = _node_state(run)
    for state in states.values():
        if state.get("status") in ("pending", "running"):
            state["status"] = status
            state["finished_at"] = now.isoformat(timespec="seconds")
    _save_node_state(run, states)
    db.commit()

    for batch in _active_batches(db, run.id):
        try:
            cancel_batch(db, batch)
        except Exception:  # noqa: BLE001
            logger.warning("批次 %s 取消失败", batch.id, exc_info=True)
    return run


def cancel_run(db: Session, run: WorkflowRun) -> WorkflowRun:
    return terminate_run(db, run, status="cancelled")


def scan_timed_out_runs(db: Session, storage: Storage | None = None, session_factory=None) -> int:
    rows = db.execute(
        select(WorkflowRun, Workflow)
        .join(Workflow, WorkflowRun.workflow_id == Workflow.id)
        .where(WorkflowRun.status == "running", Workflow.timeout_s > 0)
    ).all()
    now = utcnow()
    cancelled = 0
    for run, workflow in rows:
        if run.started_at is None:
            continue
        if run.started_at + timedelta(seconds=workflow.timeout_s) >= now:
            continue
        try:
            terminate_run(
                db,
                run,
                status="failed",
                error=f"执行超时（超过 {workflow.timeout_s} 秒）",
            )
            cancelled += 1
        except WorkflowError:
            continue
    return cancelled


def _render_params(value: Any, state_map: dict[str, dict[str, Any]]) -> Any:
    """把 `${节点.字段}` 替换成上游节点的输出变量。"""
    import re

    if isinstance(value, str):
        def replacer(match: "re.Match[str]") -> str:
            node_id, key = match.group(1), match.group(2)
            outputs = (state_map.get(node_id) or {}).get("outputs") or {}
            if key in outputs:
                return str(outputs[key])
            return match.group(0)

        return re.sub(r"\$\{([A-Za-z0-9_]+)\.([A-Za-z0-9_]+)\}", replacer, value)
    if isinstance(value, dict):
        return {key: _render_params(item, state_map) for key, item in value.items()}
    if isinstance(value, list):
        return [_render_params(item, state_map) for item in value]
    return value


def _input_spec(
    db: Session,
    node: dict[str, Any],
    node_map: dict[str, dict[str, Any]],
    state_map: dict[str, dict[str, Any]],
) -> dict[str, Any] | None:
    task = db.get(Task, node["task_id"])
    if task is None or task.package is None or task.package.type != "transform":
        return None

    dep_id = (node.get("depends_on") or [None])[0]
    dep_node = node_map.get(dep_id) if dep_id else None
    dep_state = state_map.get(dep_id) if dep_id else None
    if not dep_node or not dep_state or not dep_state.get("batch_id"):
        raise WorkflowError("转换节点缺少可用的上游批次")

    dep_task = db.get(Task, dep_node["task_id"])
    if dep_task is None or dep_task.data_source_id is None:
        raise WorkflowError("上游节点缺少数据源")

    return {
        "batch_id": dep_state["batch_id"],
        "data_source_id": dep_task.data_source_id,
        "table": dep_task.target_table or f"collector_{dep_task.id}",
        "node_id": dep_id,
    }


def _finalize_if_done(db: Session, run: WorkflowRun) -> None:
    states = _node_state(run)
    if not states:
        return
    statuses = [state.get("status") for state in states.values()]
    if any(status == "running" for status in statuses):
        return
    if any(status == "pending" for status in statuses):
        # 没有运行中的节点，剩下的 pending 只可能是未被触发的错误分支或不可达节点
        for state in states.values():
            if state.get("status") == "pending":
                state["status"] = "skipped"
        _save_node_state(run, states)
        db.commit()
        statuses = [state.get("status") for state in states.values()]

    if any(status in ("failed", "blocked") for status in statuses):
        status = "failed"
    elif any(status == "cancelled" for status in statuses):
        status = "cancelled"
    elif any(status == "partial" for status in statuses):
        status = "partial"
    else:
        status = "success"

    run.status = status
    run.finished_at = utcnow()
    db.commit()
    logger.info("工作流运行 %s 结束：%s", run.id, status)


def workflow_summary(run: WorkflowRun) -> dict[str, Any]:
    return {
        "id": run.id,
        "workflow_id": run.workflow_id,
        "status": run.status,
        "trigger_kind": run.trigger_kind,
        "stats": run.stats or {},
        "error": run.error,
        "started_at": run.started_at,
        "finished_at": run.finished_at,
        "created_at": run.created_at,
    }
"""任务分组：树形结构增删改查。"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from ..db import get_db
from ..models import Task, TaskGroup
from ..schemas import GroupCreate, GroupNode, GroupUpdate

router = APIRouter(prefix="/groups", tags=["任务分组"])


def _get_group(db: Session, group_id: int) -> TaskGroup:
    group = db.get(TaskGroup, group_id)
    if group is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"分组 {group_id} 不存在")
    return group


def _assert_valid_parent(db: Session, parent_id: int | None, *, moving_id: int | None = None) -> None:
    if parent_id is None:
        return
    cursor = db.get(TaskGroup, parent_id)
    if cursor is None:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "父分组不存在")
    seen: set[int] = set()
    while cursor is not None:
        if cursor.id == moving_id:
            raise HTTPException(status.HTTP_400_BAD_REQUEST, "不能把分组移动到自己的子分组下")
        if cursor.id in seen:  # 数据异常时防止死循环
            break
        seen.add(cursor.id)
        cursor = db.get(TaskGroup, cursor.parent_id) if cursor.parent_id else None


def _node(group: TaskGroup) -> GroupNode:
    return GroupNode(
        id=group.id,
        name=group.name,
        parent_id=group.parent_id,
        description=group.description,
        sort_order=group.sort_order,
        created_at=group.created_at,
    )


@router.get("", response_model=list[GroupNode])
def list_groups(db: Session = Depends(get_db)) -> list[GroupNode]:
    groups = db.scalars(select(TaskGroup).order_by(TaskGroup.sort_order, TaskGroup.id)).all()
    nodes = {g.id: _node(g) for g in groups}
    roots: list[GroupNode] = []
    for group in groups:
        node = nodes[group.id]
        if group.parent_id is not None and group.parent_id in nodes:
            nodes[group.parent_id].children.append(node)
        else:
            roots.append(node)
    return roots


@router.post("", response_model=GroupNode, status_code=status.HTTP_201_CREATED)
def create_group(payload: GroupCreate, db: Session = Depends(get_db)) -> GroupNode:
    _assert_valid_parent(db, payload.parent_id)
    name = payload.name.strip()
    if not name:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "分组名称不能为空")

    sibling = db.scalar(
        select(TaskGroup).where(
            TaskGroup.parent_id == payload.parent_id,
            TaskGroup.name == name,
        )
    )
    if sibling is not None:
        raise HTTPException(status.HTTP_409_CONFLICT, "同级下已存在同名分组")

    group = TaskGroup(
        name=name,
        parent_id=payload.parent_id,
        description=payload.description,
        sort_order=payload.sort_order,
    )
    db.add(group)
    db.commit()
    db.refresh(group)
    return _node(group)


@router.patch("/{group_id}", response_model=GroupNode)
def update_group(group_id: int, payload: GroupUpdate, db: Session = Depends(get_db)) -> GroupNode:
    group = _get_group(db, group_id)
    data = payload.model_dump(exclude_unset=True)

    if "parent_id" in data:
        _assert_valid_parent(db, data["parent_id"], moving_id=group_id)
        group.parent_id = data["parent_id"]
    if "name" in data:
        name = (data["name"] or "").strip()
        if not name:
            raise HTTPException(status.HTTP_400_BAD_REQUEST, "分组名称不能为空")
        sibling = db.scalar(
            select(TaskGroup).where(
                TaskGroup.parent_id == group.parent_id,
                TaskGroup.name == name,
                TaskGroup.id != group_id,
            )
        )
        if sibling is not None:
            raise HTTPException(status.HTTP_409_CONFLICT, "同级下已存在同名分组")
        group.name = name
    if "description" in data:
        group.description = data["description"]
    if "sort_order" in data:
        group.sort_order = data["sort_order"]

    db.commit()
    db.refresh(group)
    return _node(group)


@router.delete("/{group_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_group(group_id: int, db: Session = Depends(get_db)) -> None:
    group = _get_group(db, group_id)

    child_count = db.scalar(
        select(func.count()).select_from(TaskGroup).where(TaskGroup.parent_id == group_id)
    )
    if child_count:
        raise HTTPException(status.HTTP_409_CONFLICT, "该分组下还有子分组，请先移动或删除子分组")

    task_count = db.scalar(select(func.count()).select_from(Task).where(Task.group_id == group_id))
    if task_count:
        raise HTTPException(status.HTTP_409_CONFLICT, "该分组下还有任务，无法删除")

    db.delete(group)
    db.commit()
"""数据源管理：连接信息、连通性测试与目标表预览。"""

from __future__ import annotations

from pathlib import Path

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from collector_core.datasource import (
    SUPPORTED_KINDS,
    build_connection_url,
    mask_url,
    test_connection,
    validate_table_name,
)

from ..db import get_db
from ..models import DataSource, Task
from ..schemas import (
    DataSourceCreate,
    DataSourceOut,
    DataSourceTestRequest,
    DataSourceTestResult,
    DataSourceUpdate,
    TablePreview,
)
from ..security import decrypt_secret, encrypt_secret
from ..services.preview import preview_table

router = APIRouter(prefix="/datasources", tags=["数据源"])


def _get_data_source(db: Session, data_source_id: int) -> DataSource:
    data_source = db.get(DataSource, data_source_id)
    if data_source is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"数据源 {data_source_id} 不存在")
    return data_source


def _check_kind(kind: str) -> None:
    if kind not in SUPPORTED_KINDS:
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            f"暂不支持的数据源类型：{kind}，可选：{', '.join(SUPPORTED_KINDS)}",
        )


def _url_preview(kind: str, conn: dict, secret: str | None) -> str | None:
    if kind == "file":
        return None
    try:
        return mask_url(build_connection_url(kind, conn, secret))
    except ValueError:
        return None


def check_connection(kind: str, conn: dict, secret: str | None) -> tuple[bool, str]:
    if kind == "file":
        directory = (conn or {}).get("path") or ""
        if not directory:
            return False, "请填写 JSONL 文件目录"
        try:
            Path(directory).mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            return False, f"目录不可用：{exc}"
        return True, "目录可用"

    try:
        url = build_connection_url(kind, conn, secret)
    except ValueError as exc:
        return False, str(exc)
    return test_connection(url)


def _to_out(data_source: DataSource) -> DataSourceOut:
    try:
        secret = decrypt_secret(data_source.secret_encrypted)
    except Exception:  # noqa: BLE001 - 密钥变更后仍允许查看数据源
        secret = None
    conn = data_source.conn_json or {}
    return DataSourceOut(
        id=data_source.id,
        name=data_source.name,
        kind=data_source.kind,
        description=data_source.description,
        conn=conn,
        has_secret=bool(data_source.secret_encrypted),
        url_preview=_url_preview(data_source.kind, conn, secret),
        created_at=data_source.created_at,
    )


@router.get("", response_model=list[DataSourceOut])
def list_data_sources(db: Session = Depends(get_db)) -> list[DataSourceOut]:
    items = db.scalars(select(DataSource).order_by(DataSource.id)).all()
    return [_to_out(item) for item in items]


@router.post("/test", response_model=DataSourceTestResult)
def test_data_source(payload: DataSourceTestRequest) -> DataSourceTestResult:
    _check_kind(payload.kind)
    ok, message = check_connection(payload.kind, payload.conn, payload.password)
    return DataSourceTestResult(ok=ok, message=message)


@router.post("", response_model=DataSourceOut, status_code=status.HTTP_201_CREATED)
def create_data_source(payload: DataSourceCreate, db: Session = Depends(get_db)) -> DataSourceOut:
    _check_kind(payload.kind)
    if db.scalar(select(DataSource).where(DataSource.name == payload.name)):
        raise HTTPException(status.HTTP_409_CONFLICT, "数据源名称已存在")

    if not payload.skip_test:
        ok, message = check_connection(payload.kind, payload.conn, payload.password)
        if not ok:
            raise HTTPException(status.HTTP_400_BAD_REQUEST, message)

    data_source = DataSource(
        name=payload.name,
        kind=payload.kind,
        description=payload.description,
        conn_json=payload.conn or {},
        secret_encrypted=encrypt_secret(payload.password),
    )
    db.add(data_source)
    db.commit()
    db.refresh(data_source)
    return _to_out(data_source)


@router.post("/{data_source_id}/test", response_model=DataSourceTestResult)
def test_existing_data_source(
    data_source_id: int,
    db: Session = Depends(get_db),
) -> DataSourceTestResult:
    """用已保存的连接信息（含已加密密码）重新测试连通性。"""
    data_source = _get_data_source(db, data_source_id)
    secret = None
    try:
        secret = decrypt_secret(data_source.secret_encrypted)
    except Exception:  # noqa: BLE001 - 密钥变更后仍允许测试
        secret = None
    ok, message = check_connection(data_source.kind, data_source.conn_json or {}, secret)
    return DataSourceTestResult(ok=ok, message=message)


@router.patch("/{data_source_id}", response_model=DataSourceOut)
def update_data_source(
    data_source_id: int,
    payload: DataSourceUpdate,
    db: Session = Depends(get_db),
) -> DataSourceOut:
    data_source = _get_data_source(db, data_source_id)
    data = payload.model_dump(exclude_unset=True)

    if "name" in data:
        if not (data["name"] or "").strip():
            raise HTTPException(status.HTTP_400_BAD_REQUEST, "名称不能为空")
        new_name = data["name"].strip()
        duplicate = db.scalar(
            select(DataSource).where(
                DataSource.name == new_name, DataSource.id != data_source_id
            )
        )
        if duplicate is not None:
            raise HTTPException(status.HTTP_409_CONFLICT, "数据源名称已存在")
        data_source.name = new_name
    if "description" in data:
        data_source.description = data["description"]
    if "conn" in data:
        data_source.conn_json = data["conn"] or {}

    secret = payload.password
    if secret is not None:
        data_source.secret_encrypted = encrypt_secret(secret)

    if "conn" in data or secret is not None:
        current_secret = decrypt_secret(data_source.secret_encrypted)
        ok, message = check_connection(data_source.kind, data_source.conn_json or {}, current_secret)
        if not ok:
            db.rollback()
            raise HTTPException(status.HTTP_400_BAD_REQUEST, message)

    db.commit()
    db.refresh(data_source)
    return _to_out(data_source)


@router.delete("/{data_source_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_data_source(data_source_id: int, db: Session = Depends(get_db)) -> None:
    data_source = _get_data_source(db, data_source_id)
    refs = db.scalar(
        select(func.count()).select_from(Task).where(Task.data_source_id == data_source_id)
    )
    if refs:
        raise HTTPException(status.HTTP_409_CONFLICT, "已有任务使用该数据源，无法删除")
    db.delete(data_source)
    db.commit()


@router.get("/{data_source_id}/preview", response_model=TablePreview)
def preview_data_source(
    data_source_id: int,
    table: str = Query(..., min_length=1),
    batch_id: int | None = None,
    limit: int = Query(default=50, ge=1, le=500),
    db: Session = Depends(get_db),
) -> TablePreview:
    data_source = _get_data_source(db, data_source_id)
    try:
        validate_table_name(table)
    except ValueError as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc
    data = preview_table(data_source, table, batch_id=batch_id, limit=limit)
    return TablePreview(**data)
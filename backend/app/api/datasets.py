"""已写入的数据集列表。"""

from __future__ import annotations

from fastapi import APIRouter, Depends
from sqlalchemy import select
from sqlalchemy.orm import Session

from ..db import get_db
from ..models import Dataset
from ..schemas import DatasetOut

router = APIRouter(prefix="/datasets", tags=["数据集"])


@router.get("", response_model=list[DatasetOut])
def list_datasets(
    task_id: int | None = None,
    data_source_id: int | None = None,
    db: Session = Depends(get_db),
) -> list[DatasetOut]:
    stmt = select(Dataset)
    if task_id is not None:
        stmt = stmt.where(Dataset.task_id == task_id)
    if data_source_id is not None:
        stmt = stmt.where(Dataset.data_source_id == data_source_id)
    datasets = db.scalars(stmt.order_by(Dataset.updated_at.desc())).all()
    return [
        DatasetOut(
            id=item.id,
            data_source_id=item.data_source_id,
            task_id=item.task_id,
            table_name=item.table_name,
            schema_def=item.schema_def or {},
            schema_version=item.schema_version,
            record_count=item.record_count,
            updated_at=item.updated_at,
        )
        for item in datasets
    ]
"""首次启动时写入的示例数据源，方便直接验证链路。"""

from __future__ import annotations

from sqlalchemy import select

from ..config import BACKEND_DIR
from ..db import SessionLocal
from ..models import DataSource


def seed_defaults() -> None:
    data_dir = BACKEND_DIR / "data"
    with SessionLocal() as db:
        if db.scalar(select(DataSource.id).limit(1)) is not None:
            return
        data_dir.mkdir(parents=True, exist_ok=True)
        db.add(
            DataSource(
                name="本地示例库",
                kind="sqlite",
                description="本地 SQLite，用于快速验证",
                conn_json={"path": (data_dir / "demo.db").as_posix()},
            )
        )
        db.add(
            DataSource(
                name="本地文件输出",
                kind="file",
                description="采集结果以 JSONL 写入该目录",
                conn_json={"path": (data_dir / "files").as_posix()},
            )
        )
        db.commit()
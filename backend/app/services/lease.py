"""基于数据库的租约，用于多实例部署时选出唯一调度者。"""

from __future__ import annotations

from datetime import timedelta

from sqlalchemy import or_, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from ..models import RuntimeLease, utcnow


def acquire_lease(db: Session, name: str, owner: str, ttl_seconds: int = 120) -> bool:
    """获取或续租；成功返回 True。租约过期后其他实例可以接管。"""
    now = utcnow()
    expires = now + timedelta(seconds=ttl_seconds)

    result = db.execute(
        update(RuntimeLease)
        .where(
            RuntimeLease.name == name,
            or_(RuntimeLease.owner == owner, RuntimeLease.expires_at < now),
        )
        .values(owner=owner, expires_at=expires)
    )
    if result.rowcount:
        db.commit()
        return True

    if db.get(RuntimeLease, name) is None:
        db.add(RuntimeLease(name=name, owner=owner, expires_at=expires))
        try:
            db.commit()
            return True
        except IntegrityError:
            db.rollback()

    db.commit()
    return False


def release_lease(db: Session, name: str, owner: str) -> None:
    lease = db.get(RuntimeLease, name)
    if lease is not None and lease.owner == owner:
        db.delete(lease)
        db.commit()

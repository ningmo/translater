"""用户初始化与登录辅助。"""

from __future__ import annotations

import logging

from sqlalchemy import select

from ..config import settings
from ..db import SessionLocal
from ..models import User
from ..security import hash_password

logger = logging.getLogger(__name__)


def ensure_admin() -> None:
    """开启 RBAC 且没有任何用户时，用配置创建初始管理员。"""
    if not settings.rbac_enabled:
        return
    with SessionLocal() as db:
        if db.scalar(select(User.id).limit(1)) is not None:
            return
        username = settings.admin_username.strip() or "admin"
        db.add(
            User(
                username=username,
                password_hash=hash_password(settings.admin_password),
                role="admin",
                enabled=True,
            )
        )
        db.commit()
        logger.warning(
            "已创建初始管理员 %s，请尽快修改默认密码（COLLECTOR_ADMIN_PASSWORD）", username
        )

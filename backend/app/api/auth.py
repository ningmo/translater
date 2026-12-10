"""登录、用户管理与审计查询。"""

from __future__ import annotations

from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException, Request, status
from sqlalchemy import select
from sqlalchemy.orm import Session

from ..config import settings
from ..db import get_db
from ..models import AuditLog, User, utcnow
from ..schemas import (
    AuditOut,
    LoginRequest,
    LoginResponse,
    UserCreate,
    UserOut,
    UserUpdate,
)
from ..security import create_user_token, hash_password, verify_password

router = APIRouter(tags=["认证"])
users_router = APIRouter(prefix="/users", tags=["用户"])
audit_router = APIRouter(prefix="/audit", tags=["审计"])


@router.post("/auth/login", response_model=LoginResponse)
def login(payload: LoginRequest, request: Request, db: Session = Depends(get_db)) -> LoginResponse:
    user = db.scalar(select(User).where(User.username == payload.username))
    if user is None or not user.enabled or not verify_password(payload.password, user.password_hash):
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "用户名或密码错误")

    user.last_login_at = utcnow()
    db.add(
        AuditLog(
            actor=user.username,
            role=user.role,
            method="LOGIN",
            path="/api/auth/login",
            status_code=200,
            ip=request.client.host if request.client else None,
        )
    )
    db.commit()

    token, expires_at = create_user_token(user.username, user.role, user.id)
    return LoginResponse(
        token=token,
        username=user.username,
        role=user.role,
        expires_at=datetime.fromtimestamp(expires_at),
    )


@router.get("/auth/me", response_model=UserOut)
def me(request: Request, db: Session = Depends(get_db)) -> UserOut:
    actor = getattr(request.state, "actor", None)
    if not actor or actor in ("anonymous", "service", "token"):
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "未登录")
    user = db.scalar(select(User).where(User.username == actor))
    if user is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "用户不存在")
    return _user_out(user)


def _user_out(user: User) -> UserOut:
    return UserOut(
        id=user.id,
        username=user.username,
        role=user.role,
        enabled=user.enabled,
        last_login_at=user.last_login_at,
        created_at=user.created_at,
    )


@users_router.get("", response_model=list[UserOut])
def list_users(db: Session = Depends(get_db)) -> list[UserOut]:
    users = db.scalars(select(User).order_by(User.id)).all()
    return [_user_out(user) for user in users]


@users_router.post("", response_model=UserOut, status_code=status.HTTP_201_CREATED)
def create_user(payload: UserCreate, db: Session = Depends(get_db)) -> UserOut:
    if db.scalar(select(User).where(User.username == payload.username)) is not None:
        raise HTTPException(status.HTTP_409_CONFLICT, "用户名已存在")
    user = User(
        username=payload.username,
        password_hash=hash_password(payload.password),
        role=payload.role,
        enabled=True,
    )
    db.add(user)
    db.commit()
    db.refresh(user)
    return _user_out(user)


@users_router.patch("/{user_id}", response_model=UserOut)
def update_user(
    user_id: int, payload: UserUpdate, request: Request, db: Session = Depends(get_db)
) -> UserOut:
    user = db.get(User, user_id)
    if user is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "用户不存在")
    data = payload.model_dump(exclude_unset=True)
    actor = getattr(request.state, "actor", None)
    if user.username == actor and data.get("enabled") is False:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "不能停用当前登录用户")
    if "password" in data and data["password"]:
        user.password_hash = hash_password(data["password"])
    if "role" in data and data["role"]:
        user.role = data["role"]
    if "enabled" in data and data["enabled"] is not None:
        user.enabled = data["enabled"]
    db.commit()
    db.refresh(user)
    return _user_out(user)


@users_router.delete("/{user_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_user(user_id: int, request: Request, db: Session = Depends(get_db)) -> None:
    user = db.get(User, user_id)
    if user is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "用户不存在")
    if user.username == getattr(request.state, "actor", None):
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "不能删除当前登录用户")
    db.delete(user)
    db.commit()


@audit_router.get("", response_model=list[AuditOut])
def list_audit(
    limit: int = 200,
    db: Session = Depends(get_db),
) -> list[AuditOut]:
    logs = db.scalars(
        select(AuditLog).order_by(AuditLog.id.desc()).limit(max(1, min(limit, 1000)))
    ).all()
    return [
        AuditOut(
            id=log.id,
            actor=log.actor,
            role=log.role,
            method=log.method,
            path=log.path,
            status_code=log.status_code,
            ip=log.ip,
            created_at=log.created_at,
        )
        for log in logs
    ]

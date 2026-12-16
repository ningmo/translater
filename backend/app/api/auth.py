"""登录、用户管理与审计查询。"""

from __future__ import annotations

from datetime import datetime, timezone
import threading

from fastapi import APIRouter, Depends, HTTPException, Request, status
from sqlalchemy import and_, or_, select, text
from sqlalchemy.orm import Session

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

LOGIN_FAILED_PATH = "/api/auth/login"
_ADMIN_MUTATION_LOCK = threading.Lock()


def _audit(db: Session, *, actor: str, role: str, method: str, path: str, status_code: int, ip: str | None = None) -> None:
    db.add(
        AuditLog(
            actor=actor,
            role=role,
            method=method,
            path=path[:255],
            status_code=status_code,
            ip=ip,
        )
    )


@router.post("/auth/login", response_model=LoginResponse)
def login(payload: LoginRequest, request: Request, db: Session = Depends(get_db)) -> LoginResponse:
    user = db.scalar(select(User).where(User.username == payload.username))
    if user is None or not user.enabled or not verify_password(payload.password, user.password_hash):
        _audit(
            db,
            actor=payload.username or "anonymous",
            role="anonymous",
            method="LOGIN",
            path=LOGIN_FAILED_PATH,
            status_code=401,
            ip=request.client.host if request.client else None,
        )
        db.commit()
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "用户名或密码错误")

    user.last_login_at = utcnow()
    _audit(
        db,
        actor=user.username,
        role=user.role,
        method="LOGIN",
        path="/api/auth/login",
        status_code=200,
        ip=request.client.host if request.client else None,
    )
    db.commit()

    token, expires_at = create_user_token(user.username, user.role, user.id)
    return LoginResponse(
        token=token,
        username=user.username,
        role=user.role,
        expires_at=datetime.fromtimestamp(expires_at, tz=timezone.utc).replace(tzinfo=None),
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


def _begin_sqlite_immediate(db: Session) -> None:
    """SQLite 跨进程写锁：在读取前通过 BEGIN IMMEDIATE 获取 RESERVED 锁，防止多进程并发删光管理员。"""
    if db.bind is None or db.bind.dialect.name != "sqlite":
        return
    if db.new or db.dirty or db.deleted:
        return
    conn = db.connection()
    raw = getattr(conn.connection, "driver_connection", None)
    if raw is not None and getattr(raw, "in_transaction", False):
        db.rollback()
    db.execute(text("BEGIN IMMEDIATE"))


def _load_user_and_active_admins(db: Session, user_id: int) -> tuple[User | None, list[User]]:
    """在同一锁定查询中按 id 升序读取目标用户及全部启用管理员，避免跨进程竞态与死锁。"""
    _begin_sqlite_immediate(db)
    stmt = (
        select(User)
        .where(or_(User.id == user_id, and_(User.role == "admin", User.enabled.is_(True))))
        .order_by(User.id)
    )
    if db.bind is not None and db.bind.dialect.name != "sqlite":
        stmt = stmt.with_for_update()
    rows = list(db.scalars(stmt).all())
    target = next((row for row in rows if row.id == user_id), None)
    active_admins = [row for row in rows if row.role == "admin" and row.enabled]
    return target, active_admins


def _assert_last_admin(
    db: Session,
    user: User,
    *,
    new_role: str | None = None,
    disable: bool = False,
    deleting: bool = False,
    active_admins: list[User] | None = None,
) -> None:
    """禁止移除系统中最后一个启用的 admin（降权/停用/删除）。"""
    if user.role != "admin" or not user.enabled:
        return
    # 该操作不会移除其启用 admin 身份：保留角色且未停用/未删除
    if not deleting and not disable and new_role in (None, "admin"):
        return
    if active_admins is None:
        _, active_admins = _load_user_and_active_admins(db, user.id)
    other_admins = [admin.id for admin in active_admins if admin.id != user.id]
    if not other_admins:
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST, "系统中至少要保留一个启用状态的管理员"
        )


@users_router.patch("/{user_id}", response_model=UserOut)
def update_user(
    user_id: int, payload: UserUpdate, request: Request, db: Session = Depends(get_db)
) -> UserOut:
    data = payload.model_dump(exclude_unset=True)
    actor = getattr(request.state, "actor", None)
    new_role = data.get("role") if data.get("role") else None
    disable = data.get("enabled") is False
    with _ADMIN_MUTATION_LOCK:
        try:
            user, active_admins = _load_user_and_active_admins(db, user_id)
            if user is None:
                raise HTTPException(status.HTTP_404_NOT_FOUND, "用户不存在")
            if user.username == actor and disable:
                raise HTTPException(status.HTTP_400_BAD_REQUEST, "不能停用当前登录用户")
            _assert_last_admin(
                db, user, new_role=new_role, disable=disable, active_admins=active_admins
            )
            if "password" in data and data["password"]:
                user.password_hash = hash_password(data["password"])
            if "role" in data and data["role"]:
                user.role = data["role"]
            if "enabled" in data and data["enabled"] is not None:
                user.enabled = data["enabled"]
            db.commit()
            db.refresh(user)
            return _user_out(user)
        except Exception:
            db.rollback()
            raise


@users_router.delete("/{user_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_user(user_id: int, request: Request, db: Session = Depends(get_db)) -> None:
    actor = getattr(request.state, "actor", None)
    with _ADMIN_MUTATION_LOCK:
        try:
            user, active_admins = _load_user_and_active_admins(db, user_id)
            if user is None:
                raise HTTPException(status.HTTP_404_NOT_FOUND, "用户不存在")
            if user.username == actor:
                raise HTTPException(status.HTTP_400_BAD_REQUEST, "不能删除当前登录用户")
            _assert_last_admin(db, user, deleting=True, active_admins=active_admins)
            db.delete(user)
            db.commit()
        except Exception:
            db.rollback()
            raise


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

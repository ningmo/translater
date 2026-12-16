"""FastAPI 应用入口。"""

from __future__ import annotations

import hmac
import re
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from . import __version__
from .api import (
    auth,
    batches,
    datasets,
    datasources,
    exports,
    health,
    packages,
    progress,
    schedules,
    metrics,
    notifications,
    tasks,
    triggers,
    workers,
    workflows,
)
from .api import groups as groups_api
from .config import settings
from .db import SessionLocal, init_db
from .storage import get_storage
from .security import decode_user_token
from .services.auth import ensure_admin
from .services.scheduler import start_scheduler, stop_scheduler
from .services.seed import seed_defaults


def _validate_secret_key() -> None:
    """配置了 COLLECTOR_SECRET_KEY 时校验其为合法 Fernet key，避免运行时才失败。"""
    if not settings.secret_key:
        return
    try:
        from cryptography.fernet import Fernet

        Fernet(settings.secret_key.encode())
    except Exception as exc:  # noqa: BLE001 - 配置错误要在启动时暴露
        raise RuntimeError(
            "COLLECTOR_SECRET_KEY 不是合法的 Fernet key，"
            "请用 python -c \"from cryptography.fernet import Fernet;"
            "print(Fernet.generate_key().decode())\" 重新生成"
        ) from exc


@asynccontextmanager
async def lifespan(_: FastAPI):
    _validate_secret_key()
    if settings.auto_create_tables:
        init_db()
        seed_defaults()
    ensure_admin()
    if settings.scheduler_enabled:
        start_scheduler(SessionLocal, get_storage())
    yield
    if settings.scheduler_enabled:
        stop_scheduler()


app = FastAPI(
    title=settings.app_name,
    version=__version__,
    lifespan=lifespan,
    docs_url="/docs",
)

app.state.session_factory = SessionLocal


PUBLIC_PATHS = {
    f"{settings.api_prefix}/health",
    f"{settings.api_prefix}/auth/login",
}
MUTATING_METHODS = {"POST", "PUT", "PATCH", "DELETE"}


def _write_audit(
    actor: str,
    role: str,
    method: str,
    path: str,
    status_code: int,
    ip: str | None,
    factory=None,
) -> None:
    from .db import SessionLocal
    from .models import AuditLog

    try:
        session_factory = factory or SessionLocal
        with session_factory() as db:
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
            db.commit()
    except Exception:  # noqa: BLE001 - 审计失败不能影响请求
        import logging

        logging.getLogger(__name__).warning("写审计日志失败", exc_info=True)


def _rbac_user(db, payload: dict) -> tuple[str, str] | None:
    """以数据库中的当前用户为准校验令牌；停用/删除/降权后旧令牌立即失效。"""
    from .models import User

    user_id = payload.get("uid")
    username = str(payload.get("username") or "")
    user = None
    if user_id is not None:
        # 令牌携带 uid 时只按 uid 查库，并校验用户名未漂移（防伪造 uid+新用户名）
        try:
            user = db.get(User, int(user_id))
        except (TypeError, ValueError):
            user = None
        if user is not None and username and user.username != username:
            return None
    elif username:
        from sqlalchemy import select

        user = db.scalar(select(User).where(User.username == username))
    if user is None or not user.enabled:
        return None
    role = user.role if user.role in ("admin", "operator", "viewer") else "viewer"
    return user.username, role


_SSE_EVENTS_PATH_RE = re.compile(
    rf"^{re.escape(settings.api_prefix)}/batches/(\d+)/events$"
)


def _extract_query_token(request: Request) -> str | None:
    """SSE（EventSource）无法自定义请求头，允许 GET /batches/{id}/events 用 ?token= 携带令牌。"""
    if request.method != "GET":
        return None
    if not _SSE_EVENTS_PATH_RE.fullmatch(request.url.path):
        return None
    return request.query_params.get("token") or None


@app.middleware("http")
async def auth_middleware(request: Request, call_next):
    """RBAC 登录鉴权（或兼容模式的单一令牌）与写操作审计。"""
    path = request.url.path
    method = request.method

    if (
        not path.startswith(settings.api_prefix)
        or path.startswith(f"{settings.api_prefix}/hooks/")
        or path in PUBLIC_PATHS
    ):
        return await call_next(request)

    if settings.rbac_enabled:
        query_token = _extract_query_token(request)
        authorization = request.headers.get("Authorization", "")
        payload = (
            decode_user_token(authorization[7:])
            if authorization.lower().startswith("bearer ")
            else None
        )
        if payload is None and query_token:
            payload = decode_user_token(query_token)
        auth_token = settings.auth_token.strip()
        service_token = (
            bool(auth_token)
            and hmac.compare_digest(request.headers.get("X-API-Token") or "", auth_token)
        )
        if not service_token and query_token and auth_token:
            service_token = hmac.compare_digest(query_token, auth_token)

        actor_role: tuple[str, str] | None = None
        if payload:
            factory = getattr(request.app.state, "session_factory", None)
            if factory is not None:
                with factory() as db:
                    actor_role = _rbac_user(db, payload)
            else:  # pragma: no cover - 未挂接 session factory 时退化为令牌内容
                actor = str(payload.get("username") or "?")
                role = str(payload.get("role") or "viewer")
                if role not in ("admin", "operator", "viewer"):
                    role = "viewer"
                actor_role = (actor, role)
        elif service_token:
            actor_role = ("service", "service")

        if actor_role is None:
            return JSONResponse({"detail": "未登录或登录已过期"}, status_code=401)
        actor, role = actor_role

        if role == "viewer" and method in MUTATING_METHODS:
            return JSONResponse({"detail": "只读角色不能执行该操作"}, status_code=403)
        if role != "admin" and (
            path.startswith(f"{settings.api_prefix}/users")
            or path.startswith(f"{settings.api_prefix}/audit")
        ):
            return JSONResponse({"detail": "需要管理员权限"}, status_code=403)

        request.state.actor = actor
        request.state.role = role
        response = await call_next(request)
        if method in MUTATING_METHODS:
            _write_audit(
                actor,
                role,
                method,
                path,
                response.status_code,
                request.client.host if request.client else None,
                getattr(request.app.state, "session_factory", None),
            )
        return response

    # 兼容模式：单一访问令牌（SSE 允许 GET /batches/{id}/events 用 ?token=）
    auth_token = settings.auth_token.strip()
    if auth_token:
        provided = ""
        if _extract_query_token(request):
            provided = request.query_params.get("token") or ""
        if not provided:
            provided = request.headers.get("X-API-Token") or ""
        if not provided:
            authorization = request.headers.get("Authorization", "")
            if authorization.lower().startswith("bearer "):
                provided = authorization[7:]
        if not hmac.compare_digest(provided, auth_token):
            return JSONResponse({"detail": "未授权：请提供有效的访问令牌"}, status_code=401)
        request.state.actor, request.state.role = "token", "operator"
    return await call_next(request)


app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origin_list,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

for router in (
    health.router,
    groups_api.router,
    packages.router,
    datasources.router,
    tasks.router,
    batches.router,
    workers.router,
    datasets.router,
    schedules.router,
    progress.router,
    exports.router,
    workflows.router,
    workflows.runs_router,
    notifications.router,
    triggers.router,
    triggers.hooks_router,
    auth.router,
    auth.users_router,
    auth.audit_router,
):

    app.include_router(router, prefix=settings.api_prefix)

app.include_router(metrics.router)
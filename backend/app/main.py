"""FastAPI 应用入口。"""

from __future__ import annotations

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


@asynccontextmanager
async def lifespan(_: FastAPI):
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
                    path=path,
                    status_code=status_code,
                    ip=ip,
                )
            )
            db.commit()
    except Exception:  # noqa: BLE001 - 审计失败不能影响请求
        import logging

        logging.getLogger(__name__).warning("写审计日志失败", exc_info=True)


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
        authorization = request.headers.get("Authorization", "")
        payload = (
            decode_user_token(authorization[7:])
            if authorization.lower().startswith("bearer ")
            else None
        )
        service_token = bool(settings.auth_token) and (
            request.headers.get("X-API-Token") == settings.auth_token
        )

        if payload:
            actor = str(payload.get("username") or "?")
            role = str(payload.get("role") or "viewer")
            if role not in ("admin", "operator", "viewer"):
                role = "viewer"
        elif service_token:
            actor, role = "service", "service"
        else:
            return JSONResponse({"detail": "未登录或登录已过期"}, status_code=401)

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

    # 兼容模式：单一访问令牌
    token = settings.auth_token.strip()
    if token:
        provided = request.headers.get("X-API-Token") or ""
        if not provided:
            authorization = request.headers.get("Authorization", "")
            if authorization.lower().startswith("bearer "):
                provided = authorization[7:]
        if provided != token:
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
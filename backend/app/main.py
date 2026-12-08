"""FastAPI 应用入口。"""

from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from . import __version__
from .api import (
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
from .services.scheduler import start_scheduler, stop_scheduler
from .services.seed import seed_defaults


@asynccontextmanager
async def lifespan(_: FastAPI):
    if settings.auto_create_tables:
        init_db()
        seed_defaults()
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


@app.middleware("http")
async def require_api_token(request: Request, call_next):
    """配置 COLLECTOR_AUTH_TOKEN 后，/api/* 需要 X-API-Token 或 Bearer 令牌。"""
    token = settings.auth_token.strip()
    path = request.url.path
    # Webhook 用触发器自己的 token 鉴权，不需要平台访问令牌
    if path.startswith(f"{settings.api_prefix}/hooks/"):
        return await call_next(request)
    if token and path.startswith(settings.api_prefix) and path != f"{settings.api_prefix}/health":
        provided = request.headers.get("X-API-Token") or ""
        if not provided:
            authorization = request.headers.get("Authorization", "")
            if authorization.lower().startswith("bearer "):
                provided = authorization[7:]
        if provided != token:
            return JSONResponse({"detail": "未授权：请提供有效的访问令牌"}, status_code=401)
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
):

    app.include_router(router, prefix=settings.api_prefix)

app.include_router(metrics.router)
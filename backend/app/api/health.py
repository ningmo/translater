from __future__ import annotations

from fastapi import APIRouter

from .. import __version__
from ..config import settings

router = APIRouter(tags=["系统"])


@router.get("/health")
def health() -> dict[str, object]:
    return {
        "status": "ok",
        "name": settings.app_name,
        "version": __version__,
        "storage": settings.storage_backend,
        "rbac_enabled": settings.rbac_enabled,
    }
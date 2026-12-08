"""批次进度 SSE 订阅。"""

from __future__ import annotations

import asyncio

from fastapi import APIRouter, Depends, HTTPException, status
from fastapi.responses import StreamingResponse
from sqlalchemy.orm import Session

from ..db import get_db
from ..models import Batch
from ..services.progress import hub, sse_format

router = APIRouter(prefix="/batches", tags=["进度"])


@router.get("/{batch_id}/events")
async def stream_events(batch_id: int, db: Session = Depends(get_db)) -> StreamingResponse:
    if db.get(Batch, batch_id) is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"批次 {batch_id} 不存在")

    async def generator():
        loop = asyncio.get_running_loop()
        hub.attach_loop(loop)
        yield "retry: 3000\n\n"
        try:
            async for event in hub.subscribe(batch_id):
                if event.get("type") == "ping":
                    yield ": ping\n\n"
                    continue
                yield sse_format(event)
        except asyncio.CancelledError:  # pragma: no cover - 客户端断开
            raise

    return StreamingResponse(
        generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
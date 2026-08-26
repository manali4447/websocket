"""FastAPI application entry point."""

import logging

from pathlib import Path

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse

from app.api import demo, websocket
from app.core.config import settings

logging.basicConfig(
    level=getattr(logging, settings.LOG_LEVEL.upper(), logging.INFO),
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Realtime WebSocket API",
    description="App-driven real-time: HTTP/services -> Redis Pub/Sub -> WebSocket",
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"] if settings.is_development else [],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(websocket.router, prefix="/v1", tags=["websocket"])
app.include_router(demo.router, prefix="/v1", tags=["demo"])


@app.on_event("shutdown")
async def shutdown_event() -> None:
    from app.services.websocket_manager import get_websocket_manager

    manager = get_websocket_manager()
    await manager.disconnect_redis()
    logger.info("WebSocket manager Redis disconnected on shutdown")


@app.get("/health")
async def health() -> dict:
    return {"status": "ok"}


@app.get("/demo")
async def ws_demo_page() -> FileResponse:
    """Browser demo: connect WebSocket + trigger Redis publish (development only)."""
    if not settings.is_development:
        from fastapi import HTTPException

        raise HTTPException(status_code=404, detail="Not found")
    path = Path(__file__).parent.parent / "static" / "ws-demo.html"
    return FileResponse(path)

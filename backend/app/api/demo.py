"""
Development-only HTTP endpoints to trigger Redis events (no auth).

Use these to see events flow: publish -> Redis -> WebSocket -> browser.
"""

import uuid
from typing import Any, Dict, Optional

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from app.core.config import settings
from app.services.event_publisher import get_event_publisher

router = APIRouter()


def _require_dev() -> None:
    if not settings.is_development:
        raise HTTPException(status_code=404, detail="Not found")


class PublishMessageReceivedBody(BaseModel):
    tenant_id: Optional[str] = Field(None, description="Defaults to DEFAULT_TENANT_ID")
    conversation_id: str
    message_id: Optional[str] = None
    content_preview: str = "Hello from demo publisher"
    customer_name: Optional[str] = "Demo Customer"
    raw_payload: Optional[Dict[str, Any]] = None


@router.post("/demo/publish-message-received")
async def demo_publish_message_received(body: PublishMessageReceivedBody) -> dict:
    """Publish a message.received event to Redis (inbox + conversation channels)."""
    _require_dev()

    tenant_raw = body.tenant_id or settings.DEFAULT_TENANT_ID
    if not tenant_raw:
        raise HTTPException(400, "tenant_id required in body or DEFAULT_TENANT_ID in .env")

    tenant_id = uuid.UUID(tenant_raw)
    conversation_id = uuid.UUID(body.conversation_id)
    message_id = uuid.UUID(body.message_id) if body.message_id else uuid.uuid4()

    publisher = get_event_publisher()
    await publisher.publish_message_received(
        tenant_id=tenant_id,
        conversation_id=conversation_id,
        message_id=message_id,
        content_preview=body.content_preview,
        customer_name=body.customer_name,
        raw_payload=body.raw_payload or {"type": "text", "text": {"body": body.content_preview}},
    )

    return {
        "published": True,
        "type": "message.received",
        "tenant_id": str(tenant_id),
        "conversation_id": str(conversation_id),
        "message_id": str(message_id),
        "channels": [
            f"tenant:{tenant_id}:conversation:{conversation_id}",
            f"tenant:{tenant_id}:inbox",
        ],
    }

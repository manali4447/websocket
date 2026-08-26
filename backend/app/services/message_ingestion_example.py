"""
Example: publish realtime events after persisting a message (app-driven pattern).

Call this from your real message ingestion / webhook handler AFTER db.commit().
"""

import logging
import uuid
from typing import Any, Dict, Optional

from app.services.event_publisher import get_event_publisher

logger = logging.getLogger(__name__)


async def on_message_saved_to_db(
    tenant_id: uuid.UUID,
    conversation_id: uuid.UUID,
    message_id: uuid.UUID,
    content_preview: str,
    customer_name: Optional[str],
    raw_payload: Optional[Dict[str, Any]] = None,
) -> None:
    """
    Example publisher usage — runs after DB commit, must not fail ingestion.
    """
    event_publisher = get_event_publisher()
    try:
        await event_publisher.publish_message_received(
            tenant_id=tenant_id,
            conversation_id=conversation_id,
            message_id=message_id,
            content_preview=content_preview,
            customer_name=customer_name,
            raw_payload=raw_payload,
        )
    except Exception as e:
        # publish_* methods already swallow errors; this is defensive
        logger.error("Failed to publish message.received: %s", e)

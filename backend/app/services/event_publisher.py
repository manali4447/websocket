"""
Redis event publisher for app-driven real-time updates.

Publish after DB commit; failures are logged and never raised.
"""

import asyncio
import json
import logging
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Optional

import redis.asyncio as redis
from redis.asyncio import Redis

from app.core.config import settings

logger = logging.getLogger(__name__)


def _utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class EventPublisher:
    """Publishes tenant-scoped JSON events to Redis Pub/Sub channels."""

    def __init__(self, redis_url: Optional[str] = None) -> None:
        self.redis_url = redis_url or settings.REDIS_URL
        self._redis_client: Optional[Redis] = None
        self._loop_id: Optional[int] = None

    async def _ensure_connection(self) -> None:
        """Lazy connect; reconnect when the asyncio event loop changes (Celery workers)."""
        try:
            loop = asyncio.get_running_loop()
            loop_id = id(loop)
        except RuntimeError:
            loop_id = None

        if (
            self._redis_client is not None
            and self._loop_id is not None
            and loop_id != self._loop_id
        ):
            try:
                await self._redis_client.close()
            except Exception:
                pass
            self._redis_client = None
            self._loop_id = None

        if self._redis_client is None:
            try:
                self._redis_client = await redis.from_url(
                    self.redis_url,
                    encoding="utf-8",
                    decode_responses=True,
                )
                await self._redis_client.ping()
                self._loop_id = loop_id
                logger.info("EventPublisher connected to Redis")
            except Exception as e:
                logger.error("EventPublisher failed to connect to Redis: %s", e)
                self._redis_client = None

    async def connect(self) -> None:
        await self._ensure_connection()

    async def disconnect(self) -> None:
        if self._redis_client:
            try:
                await self._redis_client.close()
            except Exception:
                pass
            self._redis_client = None
            self._loop_id = None

    async def _publish(self, channel: str, event: Dict[str, Any]) -> None:
        await self._ensure_connection()
        if not self._redis_client:
            logger.warning("Redis unavailable; skipped publish to %s", channel)
            return
        try:
            await self._redis_client.publish(channel, json.dumps(event, default=str))
            logger.debug("Published %s to %s", event.get("type"), channel)
        except Exception as e:
            logger.error("Failed to publish to %s: %s", channel, e, exc_info=True)

    async def publish_message_received(
        self,
        tenant_id: uuid.UUID,
        conversation_id: uuid.UUID,
        message_id: uuid.UUID,
        content_preview: str,
        customer_name: Optional[str] = None,
        timestamp: Optional[str] = None,
        raw_payload: Optional[Dict[str, Any]] = None,
    ) -> None:
        event = {
            "type": "message.received",
            "tenant_id": str(tenant_id),
            "conversation_id": str(conversation_id),
            "message_id": str(message_id),
            "content_preview": content_preview,
            "customer_name": customer_name,
            "timestamp": timestamp or _utc_iso(),
            "raw_payload": raw_payload,
        }
        conv_channel = f"tenant:{tenant_id}:conversation:{conversation_id}"
        inbox_channel = f"tenant:{tenant_id}:inbox"
        await self._publish(conv_channel, event)
        await self._publish(inbox_channel, event)

    async def publish_message_sent(
        self,
        tenant_id: uuid.UUID,
        conversation_id: uuid.UUID,
        message_id: uuid.UUID,
        status: str = "sent",
        raw_payload: Optional[Dict[str, Any]] = None,
    ) -> None:
        event: Dict[str, Any] = {
            "type": "message.sent",
            "tenant_id": str(tenant_id),
            "conversation_id": str(conversation_id),
            "message_id": str(message_id),
            "status": status,
            "timestamp": _utc_iso(),
        }
        if raw_payload is not None:
            event["raw_payload"] = raw_payload
        conv_channel = f"tenant:{tenant_id}:conversation:{conversation_id}"
        inbox_channel = f"tenant:{tenant_id}:inbox"
        await self._publish(conv_channel, event)
        await self._publish(inbox_channel, event)

    async def publish_template_status_update(
        self,
        tenant_id: uuid.UUID,
        template_id: uuid.UUID,
        template_name: str,
        old_status: str,
        new_status: str,
        rejection_reason: Optional[Dict[str, Any]] = None,
    ) -> None:
        event: Dict[str, Any] = {
            "type": "template.status.updated",
            "tenant_id": str(tenant_id),
            "template_id": str(template_id),
            "template_name": template_name,
            "old_status": old_status,
            "new_status": new_status,
            "timestamp": _utc_iso(),
        }
        if new_status == "rejected" and rejection_reason:
            event["rejection_reason"] = rejection_reason
        await self._publish(f"tenant:{tenant_id}:templates", event)
        await self._publish(f"tenant:{tenant_id}:inbox", event)

    async def publish_campaign_execution_started(
        self,
        tenant_id: uuid.UUID,
        campaign_id: uuid.UUID,
        campaign_name: str,
        status: str,
        waba_id: Optional[uuid.UUID] = None,
        phone_number_id: Optional[uuid.UUID] = None,
        recipient_count: Optional[int] = None,
        is_resume: bool = False,
    ) -> None:
        event: Dict[str, Any] = {
            "type": "campaign.execution.started",
            "tenant_id": str(tenant_id),
            "campaign_id": str(campaign_id),
            "campaign_name": campaign_name,
            "status": status,
            "is_resume": is_resume,
            "timestamp": _utc_iso(),
        }
        if waba_id:
            event["waba_id"] = str(waba_id)
        if phone_number_id:
            event["phone_number_id"] = str(phone_number_id)
        if recipient_count is not None:
            event["recipient_count"] = recipient_count
        await self._publish(f"tenant:{tenant_id}:campaigns", event)
        await self._publish(f"tenant:{tenant_id}:inbox", event)

    async def publish_campaign_status_update(
        self,
        tenant_id: uuid.UUID,
        campaign_id: uuid.UUID,
        campaign_name: str,
        old_status: str,
        new_status: str,
        error_message: Optional[str] = None,
        waba_id: Optional[uuid.UUID] = None,
        phone_number_id: Optional[uuid.UUID] = None,
        sent_count: Optional[int] = None,
        failed_count: Optional[int] = None,
        total_recipients: Optional[int] = None,
    ) -> None:
        event: Dict[str, Any] = {
            "type": "campaign.status.updated",
            "tenant_id": str(tenant_id),
            "campaign_id": str(campaign_id),
            "campaign_name": campaign_name,
            "old_status": old_status,
            "new_status": new_status,
            "timestamp": _utc_iso(),
        }
        if error_message:
            event["error_message"] = error_message
        if waba_id:
            event["waba_id"] = str(waba_id)
        if phone_number_id:
            event["phone_number_id"] = str(phone_number_id)
        if sent_count is not None:
            event["sent_count"] = sent_count
        if failed_count is not None:
            event["failed_count"] = failed_count
        if total_recipients is not None:
            event["total_recipients"] = total_recipients
        await self._publish(f"tenant:{tenant_id}:campaigns", event)
        await self._publish(f"tenant:{tenant_id}:inbox", event)

    async def publish_custom_event(
        self,
        tenant_id: uuid.UUID,
        channel_suffix: str,
        event_type: str,
        event_data: Dict[str, Any],
    ) -> None:
        event = {
            "type": event_type,
            "tenant_id": str(tenant_id),
            "timestamp": _utc_iso(),
            **event_data,
        }
        await self._publish(f"tenant:{tenant_id}:{channel_suffix}", event)


_event_publisher: Optional[EventPublisher] = None


def get_event_publisher() -> EventPublisher:
    global _event_publisher
    if _event_publisher is None:
        _event_publisher = EventPublisher()
    return _event_publisher

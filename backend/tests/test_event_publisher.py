import json
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from app.services.event_publisher import EventPublisher


@pytest.fixture
def publisher():
    return EventPublisher(redis_url="redis://localhost:6379")


@pytest.mark.asyncio
async def test_publish_message_received_targets_expected_channels(publisher, tenant_id):
    conversation_id = uuid.uuid4()
    message_id = uuid.uuid4()

    mock_redis = AsyncMock()
    mock_redis.ping = AsyncMock()
    publisher._redis_client = mock_redis
    publisher._loop_id = id(__import__("asyncio").get_running_loop())

    await publisher.publish_message_received(
        tenant_id=tenant_id,
        conversation_id=conversation_id,
        message_id=message_id,
        content_preview="Hello",
        customer_name="Alice",
    )

    assert mock_redis.publish.await_count == 2
    channels = [call.args[0] for call in mock_redis.publish.await_args_list]
    assert f"tenant:{tenant_id}:conversation:{conversation_id}" in channels
    assert f"tenant:{tenant_id}:inbox" in channels

    payload = json.loads(mock_redis.publish.await_args_list[0].args[1])
    assert payload["type"] == "message.received"
    assert payload["tenant_id"] == str(tenant_id)


@pytest.mark.asyncio
async def test_publish_template_status_targets_templates_and_inbox(publisher, tenant_id):
    mock_redis = AsyncMock()
    publisher._redis_client = mock_redis
    publisher._loop_id = id(__import__("asyncio").get_running_loop())

    template_id = uuid.uuid4()
    await publisher.publish_template_status_update(
        tenant_id=tenant_id,
        template_id=template_id,
        template_name="Welcome",
        old_status="pending",
        new_status="approved",
    )

    channels = [call.args[0] for call in mock_redis.publish.await_args_list]
    assert f"tenant:{tenant_id}:templates" in channels
    assert f"tenant:{tenant_id}:inbox" in channels


@pytest.mark.asyncio
async def test_publish_does_not_raise_when_redis_unavailable(publisher, tenant_id):
    with patch.object(publisher, "_ensure_connection", new_callable=AsyncMock):
        publisher._redis_client = None
        await publisher.publish_message_sent(
            tenant_id=tenant_id,
            conversation_id=uuid.uuid4(),
            message_id=uuid.uuid4(),
        )

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from app.services.websocket_manager import WebSocketManager, tenant_channel


async def _never_listen():
    """Block forever so connect() can return without finishing listen loop."""
    await __import__("asyncio").sleep(3600)
    yield  # pragma: no cover


@pytest.mark.asyncio
async def test_connect_subscribes_tenant_channels_on_connect(tenant_id, user_id):
    manager = WebSocketManager()
    connection_id = "conn-1"
    conv_id = uuid.uuid4()

    mock_websocket = AsyncMock()
    mock_pubsub = AsyncMock()
    mock_pubsub.subscribe = AsyncMock()

    async def listen_gen():
        if False:
            yield {}

    mock_pubsub.listen = MagicMock(return_value=listen_gen())

    mock_redis_client = AsyncMock()
    mock_redis_client.ping = AsyncMock()
    mock_redis_client.pubsub = MagicMock(return_value=mock_pubsub)

    manager.redis_client = mock_redis_client
    with patch.object(manager, "connect_redis", new_callable=AsyncMock):
        with patch.object(
            manager, "_create_pubsub_redis_client", new_callable=AsyncMock
        ) as mock_create:
            mock_create.return_value = mock_redis_client
            with patch.object(manager, "_listen_redis", new_callable=AsyncMock):
                with patch.object(manager, "_keep_alive_ping", new_callable=AsyncMock):
                    await manager.connect(
                        websocket=mock_websocket,
                        connection_id=connection_id,
                        tenant_id=tenant_id,
                        user_id=user_id,
                        conversation_ids={conv_id},
                    )

    mock_websocket.accept.assert_awaited_once()
    subscribed = manager.subscribed_channels[connection_id]

    assert tenant_channel(tenant_id, "inbox") in subscribed
    assert tenant_channel(tenant_id, "templates") in subscribed
    assert tenant_channel(tenant_id, "campaigns") in subscribed
    assert tenant_channel(tenant_id, "notifications") in subscribed
    assert tenant_channel(tenant_id, f"user:{user_id}:notifications") in subscribed
    assert tenant_channel(tenant_id, f"conversation:{conv_id}") in subscribed

    await manager.disconnect(connection_id)

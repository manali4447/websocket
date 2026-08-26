"""
WebSocket manager: per-connection Redis Pub/Sub -> browser WebSocket forwarding.
"""

import asyncio
import json
import logging
import socket
import uuid
from typing import TYPE_CHECKING, Dict, Optional, Set

import redis.asyncio as redis
from fastapi import WebSocket, WebSocketDisconnect
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from app.core.config import settings

if TYPE_CHECKING:
    from redis.asyncio.client import PubSub

logger = logging.getLogger(__name__)


def tenant_channel(tenant_id: uuid.UUID, suffix: str) -> str:
    """Build a tenant-scoped Redis channel name."""
    return f"tenant:{tenant_id}:{suffix}"


class WebSocketManager:
    """Manages WebSocket connections and tenant-scoped Redis subscriptions."""

    PING_INTERVAL = 30
    RECONNECT_DELAY = 2
    MAX_RECONNECT_DELAY = 60
    MAX_REDIS_RETRIES = 3

    def __init__(self) -> None:
        self.active_connections: Dict[str, WebSocket] = {}
        self.connection_tenants: Dict[str, uuid.UUID] = {}
        self.redis_client: Optional[Redis] = None
        self.pubsubs: Dict[str, PubSub] = {}
        self.pubsub_redis_clients: Dict[str, Redis] = {}
        self.subscribed_channels: Dict[str, Set[str]] = {}
        self.ping_tasks: Dict[str, asyncio.Task] = {}
        self.listen_tasks: Dict[str, asyncio.Task] = {}
        self.redis_url = settings.REDIS_URL

    async def connect_redis(self) -> None:
        if self.redis_client is not None:
            return
        try:
            socket_keepalive_options = None
            if hasattr(socket, "TCP_KEEPIDLE"):
                socket_keepalive_options = {
                    socket.TCP_KEEPIDLE: 15,
                    socket.TCP_KEEPINTVL: 15,
                    socket.TCP_KEEPCNT: 3,
                }
            self.redis_client = await redis.from_url(
                self.redis_url,
                encoding="utf-8",
                decode_responses=True,
                socket_keepalive=True,
                socket_keepalive_options=socket_keepalive_options,
                socket_timeout=300,
                socket_connect_timeout=10,
                health_check_interval=30,
            )
            await self.redis_client.ping()
            logger.info("WebSocketManager connected to Redis")
        except Exception as e:
            logger.error("WebSocketManager Redis connect failed: %s", e)
            self.redis_client = None

    async def _create_pubsub_redis_client(self) -> Optional[Redis]:
        try:
            client = await redis.from_url(
                self.redis_url,
                encoding="utf-8",
                decode_responses=True,
                socket_keepalive=True,
                socket_timeout=300,
                socket_connect_timeout=10,
                health_check_interval=30,
            )
            await client.ping()
            return client
        except Exception as e:
            logger.error("Failed to create PubSub Redis client: %s", e)
            return None

    async def disconnect_redis(self) -> None:
        for connection_id in list(self.listen_tasks.keys()):
            await self.disconnect(connection_id)

        for task in list(self.ping_tasks.values()):
            if not task.done():
                task.cancel()
        self.ping_tasks.clear()
        self.listen_tasks.clear()
        self.pubsubs.clear()
        self.subscribed_channels.clear()

        for client in list(self.pubsub_redis_clients.values()):
            try:
                await client.close()
            except Exception as e:
                logger.error("Error closing PubSub Redis client: %s", e)
        self.pubsub_redis_clients.clear()

        if self.redis_client:
            await self.redis_client.close()
            self.redis_client = None
            logger.info("WebSocketManager disconnected from Redis")

    async def _keep_alive_ping(self, connection_id: str, pubsub: "PubSub") -> None:
        try:
            while connection_id in self.pubsubs:
                await asyncio.sleep(self.PING_INTERVAL)
                try:
                    await pubsub.ping()
                except (RedisConnectionError, RedisTimeoutError) as e:
                    logger.warning("PubSub ping failed for %s: %s", connection_id, e)
                    break
        except asyncio.CancelledError:
            pass

    async def _subscribe_channel(
        self, connection_id: str, pubsub: "PubSub", channel: str
    ) -> None:
        if channel not in self.subscribed_channels[connection_id]:
            await pubsub.subscribe(channel)
            self.subscribed_channels[connection_id].add(channel)
            logger.debug("Subscribed %s to %s", connection_id, channel)

    async def connect(
        self,
        websocket: WebSocket,
        connection_id: str,
        tenant_id: uuid.UUID,
        user_id: Optional[uuid.UUID] = None,
        conversation_ids: Optional[Set[uuid.UUID]] = None,
    ) -> None:
        await websocket.accept()
        self.active_connections[connection_id] = websocket
        self.connection_tenants[connection_id] = tenant_id

        await self.connect_redis()
        if not self.redis_client:
            await websocket.close(code=1011, reason="Redis connection unavailable")
            return

        pubsub_redis_client = await self._create_pubsub_redis_client()
        if not pubsub_redis_client:
            await websocket.close(code=1011, reason="Failed to create Redis PubSub connection")
            return

        self.pubsub_redis_clients[connection_id] = pubsub_redis_client
        pubsub = pubsub_redis_client.pubsub()
        self.pubsubs[connection_id] = pubsub
        self.subscribed_channels[connection_id] = set()

        for suffix in ("inbox", "templates", "campaigns", "notifications"):
            await self._subscribe_channel(
                connection_id, pubsub, tenant_channel(tenant_id, suffix)
            )

        if user_id:
            await self._subscribe_channel(
                connection_id,
                pubsub,
                tenant_channel(tenant_id, f"user:{user_id}:notifications"),
            )

        if conversation_ids:
            for conv_id in conversation_ids:
                await self._subscribe_channel(
                    connection_id,
                    pubsub,
                    tenant_channel(tenant_id, f"conversation:{conv_id}"),
                )

        self.ping_tasks[connection_id] = asyncio.create_task(
            self._keep_alive_ping(connection_id, pubsub)
        )
        self.listen_tasks[connection_id] = asyncio.create_task(
            self._listen_redis(connection_id, pubsub, websocket)
        )

        logger.info(
            "WebSocket connected connection_id=%s tenant_id=%s channels=%d",
            connection_id,
            tenant_id,
            len(self.subscribed_channels[connection_id]),
        )

    async def subscribe_to_conversation(
        self,
        connection_id: str,
        tenant_id: uuid.UUID,
        conversation_id: uuid.UUID,
    ) -> None:
        if connection_id not in self.pubsubs:
            logger.warning("subscribe_to_conversation: unknown connection %s", connection_id)
            return
        if self.connection_tenants.get(connection_id) != tenant_id:
            logger.warning(
                "subscribe_to_conversation: tenant mismatch connection=%s", connection_id
            )
            return
        await self._subscribe_channel(
            connection_id,
            self.pubsubs[connection_id],
            tenant_channel(tenant_id, f"conversation:{conversation_id}"),
        )

    async def unsubscribe_from_conversation(
        self,
        connection_id: str,
        tenant_id: uuid.UUID,
        conversation_id: uuid.UUID,
    ) -> None:
        if connection_id not in self.pubsubs:
            return
        if self.connection_tenants.get(connection_id) != tenant_id:
            return
        channel = tenant_channel(tenant_id, f"conversation:{conversation_id}")
        if channel in self.subscribed_channels.get(connection_id, set()):
            await self.pubsubs[connection_id].unsubscribe(channel)
            self.subscribed_channels[connection_id].discard(channel)
            logger.debug("Unsubscribed %s from %s", connection_id, channel)

    async def subscribe_to_templates(
        self, connection_id: str, tenant_id: uuid.UUID
    ) -> None:
        if connection_id not in self.pubsubs:
            return
        await self._subscribe_channel(
            connection_id,
            self.pubsubs[connection_id],
            tenant_channel(tenant_id, "templates"),
        )

    async def subscribe_to_campaigns(
        self, connection_id: str, tenant_id: uuid.UUID
    ) -> None:
        if connection_id not in self.pubsubs:
            return
        await self._subscribe_channel(
            connection_id,
            self.pubsubs[connection_id],
            tenant_channel(tenant_id, "campaigns"),
        )

    async def disconnect(self, connection_id: str) -> None:
        current_task = asyncio.current_task()
        for tasks in (self.ping_tasks, self.listen_tasks):
            task = tasks.pop(connection_id, None)
            if task is not None and task is not current_task and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

        pubsub = self.pubsubs.pop(connection_id, None)
        if pubsub is not None:
            try:
                await pubsub.unsubscribe()
                await pubsub.close()
            except Exception as e:
                logger.error("Error closing pubsub for %s: %s", connection_id, e)

        pubsub_redis_client = self.pubsub_redis_clients.pop(connection_id, None)
        if pubsub_redis_client is not None:
            try:
                await pubsub_redis_client.close()
            except Exception as e:
                logger.error("Error closing Redis client for %s: %s", connection_id, e)

        self.active_connections.pop(connection_id, None)
        self.connection_tenants.pop(connection_id, None)
        self.subscribed_channels.pop(connection_id, None)
        logger.info("WebSocket disconnected connection_id=%s", connection_id)

    async def _listen_redis(
        self,
        connection_id: str,
        pubsub: "PubSub",
        websocket: WebSocket,
    ) -> None:
        reconnect_delay = self.RECONNECT_DELAY
        retry_count = 0

        while connection_id in self.active_connections:
            try:
                async for message in pubsub.listen():
                    retry_count = 0
                    reconnect_delay = self.RECONNECT_DELAY

                    if message["type"] != "message":
                        continue

                    try:
                        event_data = json.loads(message["data"])
                        event_data["_channel"] = message.get("channel", "unknown")
                        await websocket.send_json(event_data)
                        logger.debug(
                            "Forwarded event connection_id=%s type=%s channel=%s",
                            connection_id,
                            event_data.get("type"),
                            message.get("channel"),
                        )
                    except json.JSONDecodeError as e:
                        logger.error("Invalid Redis message JSON: %s", e)
                    except WebSocketDisconnect:
                        break
                    except Exception as e:
                        logger.error(
                            "Error forwarding to %s: %s", connection_id, e, exc_info=True
                        )

            except WebSocketDisconnect:
                break
            except (RedisConnectionError, RedisTimeoutError) as e:
                retry_count += 1
                logger.warning(
                    "Redis error for %s (retry %d/%d): %s",
                    connection_id,
                    retry_count,
                    self.MAX_REDIS_RETRIES,
                    e,
                )
                if retry_count >= self.MAX_REDIS_RETRIES:
                    break
                if connection_id not in self.active_connections:
                    break

                await asyncio.sleep(reconnect_delay)
                reconnect_delay = min(reconnect_delay * 2, self.MAX_RECONNECT_DELAY)

                try:
                    try:
                        await pubsub.close()
                    except Exception:
                        pass
                    old_client = self.pubsub_redis_clients.pop(connection_id, None)
                    if old_client:
                        try:
                            await old_client.close()
                        except Exception:
                            pass

                    redis_client = await self._create_pubsub_redis_client()
                    if not redis_client:
                        break

                    self.pubsub_redis_clients[connection_id] = redis_client
                    pubsub = redis_client.pubsub()
                    self.pubsubs[connection_id] = pubsub

                    for channel in list(self.subscribed_channels.get(connection_id, [])):
                        await pubsub.subscribe(channel)
                    logger.info("Resubscribed Redis PubSub for %s", connection_id)
                except Exception as reconnect_error:
                    logger.error(
                        "Redis reconnect failed for %s: %s",
                        connection_id,
                        reconnect_error,
                    )
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(
                    "Unexpected listen error for %s: %s", connection_id, e, exc_info=True
                )
                break

        await self.disconnect(connection_id)


_websocket_manager: Optional[WebSocketManager] = None


def get_websocket_manager() -> WebSocketManager:
    global _websocket_manager
    if _websocket_manager is None:
        _websocket_manager = WebSocketManager()
    return _websocket_manager

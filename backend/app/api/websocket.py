"""
WebSocket endpoint: transport layer only. Business logic stays in HTTP services.

Auth is disabled for learning — pass tenant_id (and optional user_id) as query params,
or rely on DEFAULT_TENANT_ID / DEFAULT_USER_ID from .env.
"""

import json
import logging
import uuid
from typing import Optional, Set, Tuple

from fastapi import APIRouter, Query, WebSocket, WebSocketDisconnect

from app.core.config import settings
from app.services.websocket_manager import get_websocket_manager

logger = logging.getLogger(__name__)

router = APIRouter()


def resolve_connection_identity(
    tenant_id_param: Optional[str] = None,
    user_id_param: Optional[str] = None,
) -> Tuple[Optional[uuid.UUID], Optional[uuid.UUID]]:
    """
    Resolve tenant_id (required) and user_id (optional) for a WebSocket connection.

    Uses query params when provided, otherwise defaults from settings.
    """
    tenant_raw = tenant_id_param or settings.DEFAULT_TENANT_ID
    if not tenant_raw:
        return None, None

    try:
        tenant_id = uuid.UUID(str(tenant_raw))
    except (ValueError, TypeError):
        return None, None

    user_id: Optional[uuid.UUID] = None
    user_raw = user_id_param or settings.DEFAULT_USER_ID
    if user_raw:
        try:
            user_id = uuid.UUID(str(user_raw))
        except (ValueError, TypeError):
            pass

    return tenant_id, user_id


@router.websocket("/ws")
async def websocket_endpoint(
    websocket: WebSocket,
    tenant_id: Optional[str] = Query(
        None, description="Tenant UUID (defaults to DEFAULT_TENANT_ID in .env)"
    ),
    user_id: Optional[str] = Query(
        None, description="Optional user UUID (defaults to DEFAULT_USER_ID in .env)"
    ),
    conversation_ids: Optional[str] = Query(
        None, description="Comma-separated conversation UUIDs to subscribe on connect"
    ),
) -> None:
    """
    Real-time event stream over native WebSocket (no JWT).

    Example:
        ws://localhost:8000/v1/ws
        ws://localhost:8000/v1/ws?tenant_id=<uuid>&user_id=<uuid>
        ws://localhost:8000/v1/ws?conversation_ids=<uuid>,<uuid>
    """
    connection_id = str(uuid.uuid4())
    manager = get_websocket_manager()

    try:
        resolved_tenant_id, resolved_user_id = resolve_connection_identity(tenant_id, user_id)
        if not resolved_tenant_id:
            await websocket.close(code=1008, reason="tenant_id required (query param or .env)")
            return

        conversation_id_set: Optional[Set[uuid.UUID]] = None
        if conversation_ids:
            try:
                conversation_id_set = {
                    uuid.UUID(cid.strip())
                    for cid in conversation_ids.split(",")
                    if cid.strip()
                }
            except (ValueError, TypeError) as e:
                logger.warning("Invalid conversation_ids: %s", e)
                conversation_id_set = None

        await manager.connect(
            websocket=websocket,
            connection_id=connection_id,
            tenant_id=resolved_tenant_id,
            user_id=resolved_user_id,
            conversation_ids=conversation_id_set,
        )

        logger.info(
            "WebSocket session started connection_id=%s tenant_id=%s user_id=%s",
            connection_id,
            resolved_tenant_id,
            resolved_user_id,
        )

        while True:
            data = await websocket.receive_text()
            try:
                message = json.loads(data)
            except json.JSONDecodeError:
                await websocket.send_json({"type": "error", "message": "Invalid JSON format"})
                continue

            message_type = message.get("type")

            if message_type == "subscribe":
                conv_id_str = message.get("conversation_id")
                channel_type = message.get("channel")

                if channel_type == "templates":
                    await manager.subscribe_to_templates(connection_id, resolved_tenant_id)
                    await websocket.send_json(
                        {"type": "subscription_confirmed", "channel": "templates"}
                    )
                elif channel_type == "campaigns":
                    await manager.subscribe_to_campaigns(connection_id, resolved_tenant_id)
                    await websocket.send_json(
                        {"type": "subscription_confirmed", "channel": "campaigns"}
                    )
                elif conv_id_str:
                    try:
                        conv_id = uuid.UUID(str(conv_id_str))
                        await manager.subscribe_to_conversation(
                            connection_id, resolved_tenant_id, conv_id
                        )
                        await websocket.send_json(
                            {
                                "type": "subscription_confirmed",
                                "conversation_id": str(conv_id),
                            }
                        )
                    except (ValueError, TypeError):
                        await websocket.send_json(
                            {"type": "error", "message": "Invalid conversation_id"}
                        )
                else:
                    await websocket.send_json(
                        {
                            "type": "error",
                            "message": "Provide 'channel' (templates|campaigns) or 'conversation_id'",
                        }
                    )

            elif message_type == "unsubscribe":
                conv_id_str = message.get("conversation_id")
                if conv_id_str:
                    try:
                        conv_id = uuid.UUID(str(conv_id_str))
                        await manager.unsubscribe_from_conversation(
                            connection_id, resolved_tenant_id, conv_id
                        )
                        await websocket.send_json(
                            {
                                "type": "unsubscription_confirmed",
                                "conversation_id": str(conv_id),
                            }
                        )
                    except (ValueError, TypeError):
                        await websocket.send_json(
                            {"type": "error", "message": "Invalid conversation_id"}
                        )
                else:
                    await websocket.send_json(
                        {"type": "error", "message": "conversation_id required"}
                    )
            else:
                await websocket.send_json(
                    {
                        "type": "error",
                        "message": f"Unknown message type: {message_type}",
                    }
                )

    except WebSocketDisconnect:
        logger.info("WebSocket client disconnected connection_id=%s", connection_id)
    except Exception as e:
        logger.error("WebSocket endpoint error: %s", e, exc_info=True)
        try:
            await websocket.close(code=1011, reason="Internal server error")
        except Exception:
            pass
    finally:
        await manager.disconnect(connection_id)

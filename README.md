# Multi-tenant realtime WebSocket system

App-driven real-time: HTTP/services → Redis Pub/Sub → FastAPI WebSocket → browser.

**Auth is disabled** so you can focus on the data flow. Tenant scope uses `tenant_id` query params or `.env` defaults.

## What is this, in plain terms?

It's a way to push live updates to a browser without the browser having to keep asking "anything new?" (polling).

- The browser opens one long-lived connection to the server (a **WebSocket**) and just waits.
- Somewhere else in your backend — a webhook handler, a background job, an API route — something happens worth telling the UI about (a new message arrived, a campaign finished sending, a template got approved).
- That code calls a small helper (`EventPublisher`) which drops a JSON event into **Redis**, a fast in-memory message broker. Redis's job here is only "fan this out to whoever's listening" — it doesn't store the event.
- The server has a `WebSocketManager` that's listening to Redis on behalf of every connected browser. The moment an event shows up, it forwards that JSON straight down the browser's WebSocket connection.
- The browser side is just a React hook (`useWebSocket`) that receives that JSON and updates the UI — no refresh, no polling.

**Tenant** here means "customer/workspace" — every event and every subscription is scoped to a `tenant_id` so one customer never sees another's events. Auth (checking *who* is allowed to open the socket) is turned off in this repo on purpose, so you can see the publish → Redis → WebSocket → browser pipeline without also debugging JWTs.

## How realtime works

1. **Publish** — Code calls `EventPublisher.publish_*()` → JSON to Redis `tenant:{tenant_id}:...`
2. **Subscribe** — Each WebSocket connection has its own Redis Pub/Sub client; on connect it subscribes to inbox, templates, campaigns, notifications (+ user channel if `user_id` set)
3. **Forward** — `WebSocketManager` reads Redis messages, adds `"_channel"`, sends JSON to the browser
4. **UI** — React hooks update TanStack Query cache (optional)

```mermaid
sequenceDiagram
    participant Browser
    participant WS as FastAPI /v1/ws
    participant Demo as POST /v1/demo/...
    participant Pub as EventPublisher
    participant Redis as Redis Pub/Sub
    participant Mgr as WebSocketManager

    Browser->>WS: ws://host/v1/ws?tenant_id=...
    WS->>Mgr: connect(tenant_id)
    Mgr->>Redis: SUBSCRIBE tenant:{id}:inbox, ...

    Demo->>Pub: publish_message_received(...)
    Pub->>Redis: PUBLISH tenant:{id}:inbox
    Redis->>Mgr: message
    Mgr->>Browser: JSON + _channel
```

## Project structure

```
backend/
  app/
    main.py                    FastAPI app: CORS, routers, /health, /demo page, Redis shutdown hook
    core/
      config.py                Settings loaded from .env (Redis URL, default tenant/user, env)
    api/
      websocket.py             WS endpoint /v1/ws — accepts connections, handles subscribe/unsubscribe
      demo.py                  Dev-only HTTP endpoints that publish sample events (used by /demo page)
    services/
      websocket_manager.py     Tracks connections; one Redis Pub/Sub client per socket; forwards messages
      event_publisher.py       publish_*() helpers — call these from app code to emit realtime events
      message_ingestion_example.py   Example of calling the publisher after a DB commit
  static/
    ws-demo.html                Browser demo page served at /demo (connect + publish buttons)
  tests/                        pytest suite for the manager, publisher, and identity resolution
  .env / .env.example           Redis URL + default tenant/user IDs (auth is disabled)
  requirements.txt

frontend/
  lib/
    api/config.ts               buildWebSocketUrl() + default tenant/user IDs for the browser client
    hooks/
      useWebSocket.ts           Core hook: connects, reconnects, subscribe/unsubscribe, message dispatch
      useInboxWebSocket.ts, useConversationWebSocket.ts,
      useTemplateNotifications.ts, useCampaignStatusUpdates.ts,
      useNotifications.ts       Thin wrappers over useWebSocket for specific channels/events
  types/websocket.ts             TypeScript types for realtime events and control messages
  examples/usage.tsx             Sample component wiring a hook to UI
```

Everything under `backend/app/services` and `frontend/lib` is the reusable part — `websocket_manager.py` + `event_publisher.py` on the server, `useWebSocket.ts` on the client. `api/demo.py` and `static/ws-demo.html` exist only to exercise that flow without wiring up a real feature.

## Try it in 60 seconds

```bash
# Terminal 1 — Redis
redis-server

# Terminal 2 — API
cd backend && source .venv/bin/activate
uvicorn app.main:app --reload --port 8000
```

Open **http://localhost:8000/demo** in your browser:

1. Click **Connect** (WebSocket to `/v1/ws` with default tenant from `.env`)
2. Click **Publish test message** (HTTP → Redis → WebSocket → log panel)

Or use the CLI:

```bash
# Terminal 3 — listen (websocat or similar)
websocat ws://localhost:8000/v1/ws

# Terminal 4 — publish
curl -X POST http://localhost:8000/v1/demo/publish-message-received \
  -H 'Content-Type: application/json' \
  -d '{"conversation_id":"aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee","content_preview":"hi"}'
```

You should see a `message.received` event in the WebSocket client.

## Connection (no JWT)

| URL | When |
|-----|------|
| `ws://localhost:8000/v1/ws` | Uses `DEFAULT_TENANT_ID` + `DEFAULT_USER_ID` from `.env` |
| `ws://localhost:8000/v1/ws?tenant_id=<uuid>` | Explicit tenant |
| `ws://localhost:8000/v1/ws?tenant_id=<uuid>&conversation_ids=<uuid>` | + conversation channels on connect |

Defaults in `.env`:

```
DEFAULT_TENANT_ID=00000000-0000-4000-8000-000000000001
DEFAULT_USER_ID=00000000-0000-4000-8000-000000000002
```

## Frontend hook (no auth)

```typescript
import { useWebSocket } from '@/lib/hooks/useWebSocket';

useWebSocket({
  enabled: true,
  onMessage: (event) => console.log(event.type, event._channel, event),
});
```

```typescript
import { buildWebSocketUrl } from '@/lib/api/config';

const ws = new WebSocket(buildWebSocketUrl({ tenantId: '00000000-0000-4000-8000-000000000001' }));
```

## Publish from Python (same as production pattern)

```python
from app.services.event_publisher import get_event_publisher

publisher = get_event_publisher()
await publisher.publish_message_received(
    tenant_id=tenant_id,
    conversation_id=conversation_id,
    message_id=message_id,
    content_preview="Hello",
    customer_name="Alice",
)
```

## Redis channels (auto-subscribed on connect)

- `tenant:{tenant_id}:inbox`
- `tenant:{tenant_id}:templates`
- `tenant:{tenant_id}:campaigns`
- `tenant:{tenant_id}:notifications`
- `tenant:{tenant_id}:user:{user_id}:notifications` (if user_id resolved)
- `tenant:{tenant_id}:conversation:{id}` (query param or client `subscribe`)

## Tests

```bash
cd backend && pytest -v
```

## Re-enable auth later

When ready, add JWT verification back to `app/api/websocket.py` and pass `?token=` from the frontend. The publisher and manager code stay the same.

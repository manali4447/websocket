'use client';

import { useCallback, useEffect, useRef, useState } from 'react';
import { buildWebSocketUrl, DEFAULT_TENANT_ID } from '@/lib/api/config';
import type {
  RealtimeEvent,
  WebSocketControlMessage,
  WebSocketServerControlResponse,
} from '@/types/websocket';

export interface WebSocketErrorPayload {
  message: string;
  code: string;
}

export interface UseWebSocketOptions {
  tenantId?: string;
  userId?: string;
  conversationId?: string;
  conversationIds?: string[];
  onMessage?: (event: RealtimeEvent) => void;
  onError?: (error: WebSocketErrorPayload) => void;
  onOpen?: () => void;
  onClose?: () => void;
  enabled?: boolean;
}

const MAX_RECONNECT_ATTEMPTS = 5;
const BASE_RECONNECT_MS = 3000;

export function useWebSocket(options: UseWebSocketOptions = {}) {
  const [isConnected, setIsConnected] = useState(false);
  const wsRef = useRef<WebSocket | null>(null);
  const reconnectAttemptsRef = useRef(0);
  const reconnectTimeoutRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const isConnectingRef = useRef(false);

  const tenantId = options.tenantId ?? DEFAULT_TENANT_ID;
  const {
    enabled = true,
    userId,
    conversationId,
    conversationIds,
  } = options;

  const callbacksRef = useRef({
    onMessage: options.onMessage,
    onError: options.onError,
    onOpen: options.onOpen,
    onClose: options.onClose,
  });

  useEffect(() => {
    callbacksRef.current = {
      onMessage: options.onMessage,
      onError: options.onError,
      onOpen: options.onOpen,
      onClose: options.onClose,
    };
  }, [options.onMessage, options.onError, options.onOpen, options.onClose]);

  const sendControl = useCallback((message: WebSocketControlMessage) => {
    if (wsRef.current?.readyState === WebSocket.OPEN) {
      wsRef.current.send(JSON.stringify(message));
    }
  }, []);

  const subscribe = useCallback(
    (params: { conversationId?: string; channel?: 'templates' | 'campaigns' }) => {
      if (params.conversationId) {
        sendControl({ type: 'subscribe', conversation_id: params.conversationId });
      } else if (params.channel) {
        sendControl({ type: 'subscribe', channel: params.channel });
      }
    },
    [sendControl]
  );

  const unsubscribe = useCallback(
    (conversationIdToRemove: string) => {
      sendControl({ type: 'unsubscribe', conversation_id: conversationIdToRemove });
    },
    [sendControl]
  );

  const disconnect = useCallback(() => {
    isConnectingRef.current = false;
    if (reconnectTimeoutRef.current) {
      clearTimeout(reconnectTimeoutRef.current);
      reconnectTimeoutRef.current = null;
    }
    if (wsRef.current) {
      wsRef.current.close(1000, 'Manual disconnect');
      wsRef.current = null;
    }
    setIsConnected(false);
    reconnectAttemptsRef.current = 0;
  }, []);

  const connect = useCallback(() => {
    if (
      isConnectingRef.current ||
      wsRef.current?.readyState === WebSocket.CONNECTING ||
      wsRef.current?.readyState === WebSocket.OPEN
    ) {
      return;
    }
    if (!enabled || !tenantId) {
      return;
    }

    isConnectingRef.current = true;

    const initialConversationIds = [
      ...(conversationIds ?? []),
      ...(conversationId ? [conversationId] : []),
    ];

    let wsUrl: string;
    try {
      wsUrl = buildWebSocketUrl({
        tenantId,
        userId,
        conversationIds: initialConversationIds.length
          ? [...new Set(initialConversationIds)]
          : undefined,
      });
    } catch (error) {
      console.error('Invalid WebSocket URL configuration', error);
      isConnectingRef.current = false;
      return;
    }

    if (wsRef.current) {
      wsRef.current.close();
      wsRef.current = null;
    }

    const ws = new WebSocket(wsUrl);

    ws.onopen = () => {
      isConnectingRef.current = false;
      setIsConnected(true);
      reconnectAttemptsRef.current = 0;
      callbacksRef.current.onOpen?.();
    };

    ws.onmessage = (event) => {
      try {
        const data = JSON.parse(event.data) as RealtimeEvent | WebSocketServerControlResponse;
        if (
          data.type === 'subscription_confirmed' ||
          data.type === 'unsubscription_confirmed' ||
          data.type === 'error'
        ) {
          return;
        }
        callbacksRef.current.onMessage?.(data as RealtimeEvent);
      } catch (error) {
        console.error('Failed to parse WebSocket message', error);
      }
    };

    ws.onerror = () => {
      callbacksRef.current.onError?.({
        message: 'WebSocket connection error',
        code: 'WS_ERROR',
      });
      isConnectingRef.current = false;
    };

    ws.onclose = (event) => {
      isConnectingRef.current = false;
      setIsConnected(false);
      callbacksRef.current.onClose?.();

      if (!enabled || !tenantId) {
        reconnectAttemptsRef.current = 0;
        return;
      }

      if (event.code !== 1000 && reconnectAttemptsRef.current < MAX_RECONNECT_ATTEMPTS) {
        reconnectAttemptsRef.current += 1;
        reconnectTimeoutRef.current = setTimeout(
          connect,
          BASE_RECONNECT_MS * reconnectAttemptsRef.current
        );
      }
    };

    wsRef.current = ws;
  }, [tenantId, userId, enabled, conversationId, conversationIds]);

  useEffect(() => {
    if (enabled && tenantId) {
      connect();
    } else {
      disconnect();
    }
    return () => disconnect();
  }, [enabled, tenantId]);

  useEffect(() => {
    if (isConnected && conversationId) {
      subscribe({ conversationId });
    }
  }, [isConnected, conversationId, subscribe]);

  return {
    isConnected,
    connect,
    disconnect,
    subscribe,
    unsubscribe,
  };
}

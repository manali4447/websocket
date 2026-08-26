'use client';

import { useRef } from 'react';
import { useQueryClient } from '@tanstack/react-query';
import { useWebSocket } from '@/lib/hooks/useWebSocket';
import type { NotificationCreatedEvent, RealtimeEvent } from '@/types/websocket';

/**
 * Global header hook: listens for notification.created on tenant/user channels.
 * Backend auto-subscribes notifications channels on WebSocket connect.
 */
export function useNotifications(enabled = true): void {
  const queryClient = useQueryClient();
  const processedRef = useRef<Set<string>>(new Set());

  useWebSocket({
    enabled,
    onMessage: (event: RealtimeEvent) => {
      if (event.type !== 'notification.created') return;
      const n = event as NotificationCreatedEvent;
      const key = `${n.notification_id}-${n.created_at}`;
      if (processedRef.current.has(key)) return;
      processedRef.current.add(key);

      queryClient.invalidateQueries({ queryKey: ['notifications'] });
      queryClient.invalidateQueries({ queryKey: ['notifications-unread-count'] });
    },
  });
}

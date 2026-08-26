'use client';

import { useQueryClient } from '@tanstack/react-query';
import { useWebSocket } from '@/lib/hooks/useWebSocket';
import type { MessageReceivedEvent, MessageSentEvent, RealtimeEvent } from '@/types/websocket';

/**
 * Inbox page: live conversation list updates from inbox channel events.
 */
export function useInboxWebSocket(enabled = true): void {
  const queryClient = useQueryClient();

  useWebSocket({
    enabled,
    onMessage: (event: RealtimeEvent) => {
      if (event.type === 'message.received' || event.type === 'message.sent') {
        const msg = event as MessageReceivedEvent | MessageSentEvent;
        queryClient.invalidateQueries({ queryKey: ['conversations'] });
        if (msg.conversation_id) {
          queryClient.invalidateQueries({
            queryKey: ['conversation', msg.conversation_id],
          });
        }
      }
    },
  });
}

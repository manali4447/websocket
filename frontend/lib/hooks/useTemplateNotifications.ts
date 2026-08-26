'use client';

import { useRef } from 'react';
import { useQueryClient } from '@tanstack/react-query';
import { useWebSocket } from '@/lib/hooks/useWebSocket';
import type { RealtimeEvent, TemplateStatusUpdatedEvent } from '@/types/websocket';

/**
 * Templates page: react to template.status.updated (dedupe inbox + templates channels).
 */
export function useTemplateNotifications(enabled = true): void {
  const queryClient = useQueryClient();
  const processedRef = useRef<Set<string>>(new Set());

  useWebSocket({
    enabled,
    onMessage: (event: RealtimeEvent) => {
      if (event.type !== 'template.status.updated') return;
      const t = event as TemplateStatusUpdatedEvent;
      const key = `${t.template_id}-${t.new_status}-${t.timestamp}`;
      if (processedRef.current.has(key)) return;
      processedRef.current.add(key);

      queryClient.invalidateQueries({ queryKey: ['templates'] });
      queryClient.invalidateQueries({ queryKey: ['template', t.template_id] });
    },
  });
}

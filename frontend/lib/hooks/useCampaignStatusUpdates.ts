'use client';

import { useRef } from 'react';
import { useQueryClient } from '@tanstack/react-query';
import { useWebSocket } from '@/lib/hooks/useWebSocket';
import type {
  CampaignExecutionStartedEvent,
  CampaignStatusUpdatedEvent,
  RealtimeEvent,
} from '@/types/websocket';

/**
 * Broadcasts/campaigns page: patch React Query cache on campaign events.
 */
export function useCampaignStatusUpdates(enabled = true): void {
  const queryClient = useQueryClient();
  const processedRef = useRef<Set<string>>(new Set());

  useWebSocket({
    enabled,
    onMessage: (event: RealtimeEvent) => {
      if (
        event.type !== 'campaign.status.updated' &&
        event.type !== 'campaign.execution.started'
      ) {
        return;
      }

      const campaignId =
        (event as CampaignStatusUpdatedEvent).campaign_id ||
        (event as CampaignExecutionStartedEvent).campaign_id;
      if (!campaignId) return;

      const dedupeKey =
        event.type === 'campaign.status.updated'
          ? `${campaignId}-${(event as CampaignStatusUpdatedEvent).new_status}-${event.timestamp}`
          : `${campaignId}-started-${event.timestamp}`;

      if (processedRef.current.has(dedupeKey)) return;
      processedRef.current.add(dedupeKey);

      if (event.type === 'campaign.execution.started') {
        const started = event as CampaignExecutionStartedEvent;
        patchCampaign(queryClient, campaignId, { status: started.status });
        return;
      }

      const updated = event as CampaignStatusUpdatedEvent;
      patchCampaign(queryClient, campaignId, {
        status: updated.new_status,
        sent_count: updated.sent_count,
        failed_count: updated.failed_count,
        total_recipients: updated.total_recipients,
        error_message: updated.error_message ?? undefined,
      });
    },
  });
}

function patchCampaign(
  queryClient: ReturnType<typeof useQueryClient>,
  campaignId: string,
  patch: Record<string, unknown>
): void {
  queryClient.setQueriesData<{ campaigns?: Array<Record<string, unknown>> }>(
    { queryKey: ['campaigns'] },
    (old) => {
      if (!old?.campaigns) return old;
      return {
        ...old,
        campaigns: old.campaigns.map((c) =>
          String(c.id) === campaignId ? { ...c, ...patch } : c
        ),
      };
    }
  );
  queryClient.setQueryData(['campaign', campaignId], (old: Record<string, unknown> | undefined) =>
    old ? { ...old, ...patch } : old
  );
}

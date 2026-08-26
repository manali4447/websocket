'use client';

/**
 * Usage examples — wire these in your Next.js app layout/pages.
 */
import { useConversationWebSocket } from '@/lib/hooks/useConversationWebSocket';
import { useInboxWebSocket } from '@/lib/hooks/useInboxWebSocket';
import { useNotifications } from '@/lib/hooks/useNotifications';
import { useTemplateNotifications } from '@/lib/hooks/useTemplateNotifications';
import { useCampaignStatusUpdates } from '@/lib/hooks/useCampaignStatusUpdates';
import { useWebSocket } from '@/lib/hooks/useWebSocket';

/** Global header: notification bell live updates */
export function HeaderRealtime() {
  useNotifications(true);
  return null;
}

/** Inbox page: conversation list live updates */
export function InboxPageRealtime() {
  useInboxWebSocket(true);
  return null;
}

/** Conversation detail: message thread live updates */
export function ConversationDetailRealtime({
  conversationId,
}: {
  conversationId: string;
}) {
  useConversationWebSocket({ conversationId });
  return null;
}

/** Templates page */
export function TemplatesPageRealtime() {
  useTemplateNotifications(true);
  return null;
}

/** Broadcasts / campaigns page */
export function BroadcastsPageRealtime() {
  useCampaignStatusUpdates(true);
  return null;
}

/** Low-level: manual subscribe to another conversation */
export function ManualSubscribeExample() {
  const { isConnected, subscribe, unsubscribe } = useWebSocket({ enabled: true });

  const joinConversation = (id: string) => {
    if (isConnected) subscribe({ conversationId: id });
  };

  const leaveConversation = (id: string) => {
    if (isConnected) unsubscribe(id);
  };

  return { joinConversation, leaveConversation };
}

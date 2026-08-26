'use client';

import { useQueryClient } from '@tanstack/react-query';
import { useWebSocket } from '@/lib/hooks/useWebSocket';
import type { MessageReceivedEvent, MessageSentEvent, RealtimeEvent } from '@/types/websocket';

interface ConversationMessagesCache {
  messages: Array<Record<string, unknown>>;
  pagination?: Record<string, unknown>;
}

function isMediaPayload(raw: Record<string, unknown> | undefined): boolean {
  if (!raw) return false;
  return !!(raw.image || raw.video || raw.audio || raw.document);
}

interface UseConversationWebSocketOptions {
  conversationId: string | undefined;
  setOptimisticMessages?: React.Dispatch<React.SetStateAction<Array<Record<string, unknown>>>>;
  optimisticMessageIdMap?: React.MutableRefObject<Map<string, string>>;
}

/**
 * Conversation-scoped realtime: updates React Query cache for messages.
 */
export function useConversationWebSocket({
  conversationId,
  setOptimisticMessages,
  optimisticMessageIdMap,
}: UseConversationWebSocketOptions): void {
  const queryClient = useQueryClient();

  useWebSocket({
    conversationId,
    enabled: !!conversationId,
    onMessage: (event: RealtimeEvent) => {
      if (!conversationId) return;

      if (event.type === 'message.received') {
        handleMessageReceived(
          queryClient,
          conversationId,
          event as MessageReceivedEvent,
          setOptimisticMessages
        );
      } else if (event.type === 'message.sent') {
        handleMessageSent(
          queryClient,
          conversationId,
          event as MessageSentEvent,
          setOptimisticMessages,
          optimisticMessageIdMap
        );
      }
    },
  });
}

function handleMessageReceived(
  queryClient: ReturnType<typeof useQueryClient>,
  conversationId: string,
  event: MessageReceivedEvent,
  setOptimisticMessages?: UseConversationWebSocketOptions['setOptimisticMessages']
): void {
  if (event.conversation_id !== conversationId) return;

  const raw = event.raw_payload as Record<string, unknown> | undefined;
  if (isMediaPayload(raw)) {
    queryClient.invalidateQueries({ queryKey: ['conversation-messages', conversationId] });
    return;
  }

  const newMessage = {
    id: String(event.message_id),
    direction: 'inbound',
    content_type: (raw?.type as string) || 'text',
    content: (raw as { text?: { body?: string } })?.text?.body || '',
    status: 'received',
    created_at: event.timestamp || new Date().toISOString(),
    message_metadata: { raw_payload: raw },
  };

  queryClient.setQueryData<ConversationMessagesCache>(
    ['conversation-messages', conversationId],
    (old) => {
      if (!old) return old;
      const exists = old.messages.some((m) => String(m.id) === String(event.message_id));
      if (exists) return old;
      return { ...old, messages: [...old.messages, newMessage] };
    }
  );

  setOptimisticMessages?.((prev) => prev);
}

function handleMessageSent(
  queryClient: ReturnType<typeof useQueryClient>,
  conversationId: string,
  event: MessageSentEvent,
  setOptimisticMessages?: UseConversationWebSocketOptions['setOptimisticMessages'],
  optimisticMessageIdMap?: React.MutableRefObject<Map<string, string>>
): void {
  if (event.conversation_id !== conversationId || !event.message_id || !event.status) return;

  const messageIdStr = String(event.message_id);
  const eventTimestamp = event.timestamp || new Date().toISOString();
  const raw = event.raw_payload as Record<string, unknown> | undefined;

  if (isMediaPayload(raw)) {
    queryClient.invalidateQueries({ queryKey: ['conversation-messages', conversationId] });
    return;
  }

  setOptimisticMessages?.((prev) =>
    prev.map((opt) => {
      const realId = optimisticMessageIdMap?.current.get(String(opt.id));
      if (realId !== messageIdStr && String(opt.id) !== messageIdStr) return opt;
      const meta = { ...(opt.message_metadata as Record<string, unknown> | undefined) };
      if (event.status === 'delivered') meta.delivered_at = eventTimestamp;
      if (event.status === 'read') {
        meta.read_at = eventTimestamp;
        meta.delivered_at = meta.delivered_at || eventTimestamp;
      }
      return { ...opt, status: event.status, message_metadata: meta };
    })
  );

  queryClient.setQueryData<ConversationMessagesCache>(
    ['conversation-messages', conversationId],
    (old) => {
      if (!old) return old;
      return {
        ...old,
        messages: old.messages.map((msg) => {
          if (String(msg.id) !== messageIdStr) return msg;
          const meta = {
            ...((msg.message_metadata as Record<string, unknown>) || {}),
          };
          if (raw) meta.raw_payload = raw;
          if (event.status === 'delivered') meta.delivered_at = eventTimestamp;
          if (event.status === 'read') {
            meta.read_at = eventTimestamp;
            meta.delivered_at = meta.delivered_at || eventTimestamp;
          }
          return { ...msg, status: event.status, message_metadata: meta };
        }),
      };
    }
  );
}

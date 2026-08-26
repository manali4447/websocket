/** Base fields present on all realtime events forwarded from the server. */
export interface RealtimeEventBase {
  type: string;
  tenant_id: string;
  timestamp?: string;
  _channel?: string;
}

export interface MessageReceivedEvent extends RealtimeEventBase {
  type: 'message.received';
  conversation_id: string;
  message_id: string;
  content_preview: string;
  customer_name: string | null;
  raw_payload?: Record<string, unknown>;
}

export interface MessageSentEvent extends RealtimeEventBase {
  type: 'message.sent';
  conversation_id: string;
  message_id: string;
  status: 'sent' | 'delivered' | 'read' | 'failed';
  raw_payload?: Record<string, unknown>;
}

export interface TemplateStatusUpdatedEvent extends RealtimeEventBase {
  type: 'template.status.updated';
  template_id: string;
  template_name: string;
  old_status: string;
  new_status: string;
  rejection_reason?: Record<string, unknown>;
}

export interface CampaignExecutionStartedEvent extends RealtimeEventBase {
  type: 'campaign.execution.started';
  campaign_id: string;
  campaign_name: string;
  status: string;
  is_resume?: boolean;
  recipient_count?: number;
}

export interface CampaignStatusUpdatedEvent extends RealtimeEventBase {
  type: 'campaign.status.updated';
  campaign_id: string;
  campaign_name: string;
  old_status: string;
  new_status: string;
  error_message?: string | null;
  sent_count?: number;
  failed_count?: number;
  total_recipients?: number;
}

export interface NotificationCreatedEvent extends RealtimeEventBase {
  type: 'notification.created';
  notification_id: string;
  notification_type: string;
  title: string;
  message: string;
  severity: 'info' | 'success' | 'warning' | 'error';
  created_at: string;
}

export type RealtimeEvent =
  | MessageReceivedEvent
  | MessageSentEvent
  | TemplateStatusUpdatedEvent
  | CampaignExecutionStartedEvent
  | CampaignStatusUpdatedEvent
  | NotificationCreatedEvent
  | (RealtimeEventBase & Record<string, unknown>);

export interface WebSocketControlMessage {
  type: 'subscribe' | 'unsubscribe';
  conversation_id?: string;
  channel?: 'templates' | 'campaigns';
}

export interface WebSocketServerControlResponse {
  type:
    | 'subscription_confirmed'
    | 'unsubscription_confirmed'
    | 'error';
  channel?: string;
  conversation_id?: string;
  message?: string;
}

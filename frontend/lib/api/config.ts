const API_BASE_URL =
  process.env.NEXT_PUBLIC_API_BASE_URL || 'http://localhost:8000';

/** Default tenant when not passed explicitly (must match backend DEFAULT_TENANT_ID). */
export const DEFAULT_TENANT_ID =
  process.env.NEXT_PUBLIC_DEFAULT_TENANT_ID || '00000000-0000-4000-8000-000000000001';

export const DEFAULT_USER_ID =
  process.env.NEXT_PUBLIC_DEFAULT_USER_ID || '00000000-0000-4000-8000-000000000002';

export const API_CONFIG = {
  BASE_URL: API_BASE_URL,
} as const;

export interface BuildWebSocketUrlOptions {
  tenantId?: string;
  userId?: string;
  conversationIds?: string[];
}

/** Build native WebSocket URL for /v1/ws (no auth). */
export function buildWebSocketUrl(options: BuildWebSocketUrlOptions = {}): string {
  const apiUrl = new URL(API_CONFIG.BASE_URL);
  const wsProtocol = apiUrl.protocol === 'https:' ? 'wss' : 'ws';
  const params = new URLSearchParams();
  const tenantId = options.tenantId ?? DEFAULT_TENANT_ID;
  if (tenantId) params.set('tenant_id', tenantId);
  if (options.userId) params.set('user_id', options.userId);
  if (options.conversationIds?.length) {
    params.set('conversation_ids', options.conversationIds.join(','));
  }
  const qs = params.toString();
  return `${wsProtocol}://${apiUrl.host}/v1/ws${qs ? `?${qs}` : ''}`;
}

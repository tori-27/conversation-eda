export const CONVERSATION_STATUSES = [
  'OPEN',
  'WAITING',
  'SOLVED',
  'CLOSED',
] as const;

export type ConversationStatus = (typeof CONVERSATION_STATUSES)[number];

import { z } from 'zod';
import { CONVERSATION_STATUSES } from '../../domain/conversation-status.js';

const status = z.enum(CONVERSATION_STATUSES);

export const createConversationSchema = z.object({
  customerId: z.string().min(1),
  channel: z.string().min(1),
  status: status.default('OPEN'),
  agentId: z.string().min(1).nullable().default(null),
  queue: z.string().min(1).nullable().default(null),
});

// PUT = full replacement: every field is required (nullable ones must be sent as null).
export const replaceConversationSchema = z.object({
  customerId: z.string().min(1),
  channel: z.string().min(1),
  status,
  agentId: z.string().min(1).nullable(),
  queue: z.string().min(1).nullable(),
});

export type CreateConversationDto = z.infer<typeof createConversationSchema>;
export type ConversationDto = z.infer<typeof replaceConversationSchema>;

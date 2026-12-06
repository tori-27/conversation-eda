/**
 * Pure comparison logic: Postgres rows vs the events in Kafka.
 * Types are declared here on purpose instead of imported from the service:
 * the checker is an independent judge and must not share the service's code (or bugs).
 */

export interface State {
  id: string;
  customerId: string;
  channel: string;
  status: string;
  agentId: string | null;
  queue: string | null;
  updatedAt: string;
}

export interface ConversationEvent {
  type: string;
  conversationId: string;
  before?: State;
  after: State;
  occurredAt: string;
}

export type Reason =
  | 'missing-row' // events exist, row does not: phantom create (bug 2)
  | 'missing-events' // row exists, no events: lost publish
  | 'snapshot-mismatch' // last event's `after` != row: phantom update (bug 2)
  | 'typed-divergence'; // a consumer applying events by type ends up != row (bugs 1, 3)

export interface Verdict {
  id: string;
  reasons: Reason[];
  brokenChainEvents: number; // events whose `before` != previous event's `after`
  row?: State;
  lastAfter?: State;
  typed?: Pick<State, 'status' | 'agentId' | 'queue'> | null;
  eventTypes: string[];
}

const FIELDS = [
  'customerId',
  'channel',
  'status',
  'agentId',
  'queue',
  'updatedAt',
] as const;
const sameState = (a: State, b: State) => FIELDS.every((f) => a[f] === b[f]);

const STATUS_BY_TYPE: Record<string, string> = {
  ConversationSolved: 'SOLVED',
  ConversationClosed: 'CLOSED',
  ConversationReopened: 'OPEN',
  ConversationWaiting: 'WAITING',
};

/**
 * Replays events the way a typical consumer does: it trusts the event TYPE and
 * reads only the field that type is about (Assigned → agentId, Solved → status...).
 * This is what an agent dashboard would show.
 */
export function typedReplay(
  events: ConversationEvent[],
): Pick<State, 'status' | 'agentId' | 'queue'> | null {
  let s: Pick<State, 'status' | 'agentId' | 'queue'> | null = null;
  for (const e of events) {
    if (e.type === 'ConversationOpened') {
      s = {
        status: e.after.status,
        agentId: e.after.agentId,
        queue: e.after.queue,
      };
      continue;
    }
    if (!s) return null; // an update before any Opened: the consumer has no base state
    const status = STATUS_BY_TYPE[e.type];
    if (status) s = { ...s, status };
    else if (e.type === 'ConversationAssigned')
      s = { ...s, agentId: e.after.agentId };
    else if (e.type === 'ConversationRequeued')
      s = { ...s, queue: e.after.queue };
    // ConversationUpdated: nothing to apply
  }
  return s;
}

/** `events` must be in log order (same key → same partition → offset order). */
export function judge(
  id: string,
  row: State | undefined,
  events: ConversationEvent[],
): Verdict {
  const reasons: Reason[] = [];
  const last = events.at(-1);

  let brokenChainEvents = 0;
  for (let i = 1; i < events.length; i++) {
    const before = events[i]!.before;
    if (before && !sameState(before, events[i - 1]!.after)) brokenChainEvents++;
  }

  const typed = events.length ? typedReplay(events) : null;

  if (!row && events.length) reasons.push('missing-row');
  if (row && !events.length) reasons.push('missing-events');
  if (row && last) {
    if (!sameState(last.after, row)) reasons.push('snapshot-mismatch');
    if (
      !typed ||
      typed.status !== row.status ||
      typed.agentId !== row.agentId ||
      typed.queue !== row.queue
    ) {
      reasons.push('typed-divergence');
    }
  }

  return {
    id,
    reasons,
    brokenChainEvents,
    row,
    lastAfter: last?.after,
    typed,
    eventTypes: events.map((e) => e.type),
  };
}

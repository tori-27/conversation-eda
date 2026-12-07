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

/**
 * Why the row and the last event differ (only set for snapshot-mismatch):
 *  - final-state-not-last:    some event carries the row's state, but other events
 *                             follow it. Phantom update (before_commit) or an
 *                             out-of-order send (after_commit).
 *  - final-state-unpublished: no event carries the row's state at all: the last
 *                             committed change never reached Kafka (lost event).
 */
export type MismatchKind = 'final-state-not-last' | 'final-state-unpublished';

export interface Verdict {
  id: string;
  reasons: Reason[];
  mismatchKind?: MismatchKind;
  brokenChainEvents: number; // events whose `before` != previous event's `after`
  lostUpdateEvents: number; // events that wrote back a value another write had changed
  outOfOrderEvents: number; // events that appear before the event they were based on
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
const BUSINESS_FIELDS = ['status', 'agentId', 'queue'] as const;

/**
 * Lost update: event `e` silently put back a value that the previous event `prev`
 * had just changed. Two ways it shows up in the log:
 *  a) stale read in the service: e.before is not prev.after, and for a field prev
 *     changed, e wrote its old value back without meaning to change it.
 *  b) stale body from the client (GET, someone else's PUT, then our full PUT): the
 *     chain looks intact (e.before === prev.after), but e changes 2+ fields and one
 *     of them returns to prev.before. A real agent action changes one field, so the
 *     extra change is the overwrite. Same-field overwrites are not counted: a lower bound.
 */
function overwritesPrevious(prev: ConversationEvent, e: ConversationEvent) {
  const b = e.before;
  if (!b) return false;
  if (!sameState(b, prev.after)) {
    return BUSINESS_FIELDS.some(
      (f) => prev.after[f] !== b[f] && e.after[f] === b[f],
    );
  }
  const p = prev.before;
  if (!p) return false;
  const changed = BUSINESS_FIELDS.filter((f) => e.after[f] !== b[f]);
  return (
    changed.length >= 2 &&
    changed.some((f) => p[f] !== prev.after[f] && e.after[f] === p[f])
  );
}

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
  let mismatchKind: MismatchKind | undefined;
  const last = events.at(-1);

  let brokenChainEvents = 0;
  let lostUpdateEvents = 0;
  for (let i = 1; i < events.length; i++) {
    const before = events[i]!.before;
    if (before && !sameState(before, events[i - 1]!.after)) brokenChainEvents++;
    if (overwritesPrevious(events[i - 1]!, events[i]!)) lostUpdateEvents++;
  }

  // Out of order: event j was computed FROM the state of an event i that sits LATER
  // in the log (events[j].before === events[i].after, i > j). Effect before cause.
  let outOfOrderEvents = 0;
  for (let j = 0; j < events.length; j++) {
    const before = events[j]!.before;
    if (!before) continue;
    for (let i = j + 1; i < events.length; i++) {
      if (sameState(before, events[i]!.after)) {
        outOfOrderEvents++;
        break;
      }
    }
  }

  const typed = events.length ? typedReplay(events) : null;

  if (!row && events.length) reasons.push('missing-row');
  if (row && !events.length) reasons.push('missing-events');
  if (row && last) {
    if (!sameState(last.after, row)) {
      reasons.push('snapshot-mismatch');
      mismatchKind = events.some((e) => sameState(e.after, row))
        ? 'final-state-not-last'
        : 'final-state-unpublished';
    }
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
    mismatchKind,
    brokenChainEvents,
    lostUpdateEvents,
    outOfOrderEvents,
    row,
    lastAfter: last?.after,
    typed,
    eventTypes: events.map((e) => e.type),
  };
}

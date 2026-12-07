/**
 * checker: an independent judge of end-to-end invariants.
 *
 * Reads the whole Kafka topic and the Postgres table separately, groups events by
 * conversation, and checks for every conversation:
 *   - missing-row        events exist but the row does not (phantom create)
 *   - missing-events     the row exists but no event was ever published
 *   - snapshot-mismatch  the last event's `after` differs from the row (phantom update)
 *   - typed-divergence   a consumer that applies events by type ends in a different
 *                        state than the row (lost updates, guessed event types)
 * plus per-event evidence:
 *   - broken chain   an event whose `before` is not the previous `after` (stale read)
 *   - lost update    a stale event that wrote back a value the previous write changed
 *   - out of order   an event that sits before the event it was computed from
 *
 * Usage: make checker [RUN_ID=<id printed by chaos>] [ARGS="--out result.json"]
 * Pushes the summary to the Prometheus Pushgateway, so Grafana shows it.
 */
import { writeFileSync } from 'node:fs';
import { parseArgs } from 'node:util';
import pg from 'pg';
import {
  type ConversationEvent,
  type State,
  type Verdict,
  judge,
} from './checks.js';
import { readTopic } from './kafka.js';

const { values: args } = parseArgs({
  options: {
    'run-id': { type: 'string', default: process.env.RUN_ID ?? '' },
    examples: { type: 'string', default: '5' },
    out: { type: 'string' }, // also write the summary as JSON (used by make baseline)
  },
});

const env = (name: string, fallback?: string): string => {
  const v = process.env[name] ?? fallback;
  if (!v) {
    console.error(`Missing ${name} (see .env.example)`);
    process.exit(1);
  }
  return v;
};

const DATABASE_URL = env('DATABASE_URL');
const BROKERS = env('KAFKA_BROKERS')
  .split(',')
  .map((b) => b.trim());
const TOPIC = env('KAFKA_TOPIC');
const PUSHGATEWAY_URL = env('PUSHGATEWAY_URL', 'http://localhost:9091');
const RUN_ID = args['run-id'];
const PREFIX = RUN_ID ? `chaos-${RUN_ID}-` : '';

interface Row {
  id: string;
  customer_id: string;
  channel: string;
  status: string;
  agent_id: string | null;
  queue: string | null;
  updated_at: Date;
}

async function loadRows(): Promise<Map<string, State>> {
  const client = new pg.Client({ connectionString: DATABASE_URL });
  await client.connect();
  try {
    const { rows } = await client.query<Row>(
      'SELECT * FROM conversations WHERE customer_id LIKE $1',
      [`${PREFIX}%`],
    );
    return new Map(
      rows.map((r) => [
        r.id,
        {
          id: r.id,
          customerId: r.customer_id,
          channel: r.channel,
          status: r.status,
          agentId: r.agent_id,
          queue: r.queue,
          updatedAt: r.updated_at.toISOString(),
        },
      ]),
    );
  } finally {
    await client.end();
  }
}

async function loadEvents(): Promise<{
  byId: Map<string, ConversationEvent[]>;
  total: number;
}> {
  const raw = await readTopic(BROKERS, TOPIC);
  raw.sort((a, b) => a.partition - b.partition || a.offset - b.offset);
  const byId = new Map<string, ConversationEvent[]>();
  let total = 0;
  for (const m of raw) {
    let e: ConversationEvent;
    try {
      e = JSON.parse(m.value) as ConversationEvent;
    } catch {
      continue; // not one of ours
    }
    if (!e.after?.customerId?.startsWith(PREFIX)) continue;
    total++;
    const list = byId.get(e.conversationId) ?? [];
    list.push(e);
    byId.set(e.conversationId, list);
  }
  return { byId, total };
}

const pct = (n: number, of: number) =>
  of ? `${((100 * n) / of).toFixed(1)}%` : '-';

function explain(v: Verdict): string {
  const s = (x?: Pick<State, 'status' | 'agentId' | 'queue'> | null) =>
    x ? `${x.status}/${x.agentId ?? '∅'}/${x.queue ?? '∅'}` : 'none';
  return [
    `  ${v.id}  [${v.reasons.join(', ')}${v.mismatchKind ? ` (${v.mismatchKind})` : ''}]`,
    `    events:        ${v.eventTypes.join(' → ') || 'none'}`,
    `    postgres:      ${s(v.row)}${v.row ? `  @${v.row.updatedAt}` : ''}`,
    `    last after:    ${s(v.lastAfter)}${v.lastAfter ? `  @${v.lastAfter.updatedAt}` : ''}`,
    `    typed replay:  ${s(v.typed)}   (status/agent/queue)`,
  ].join('\n');
}

async function push(metrics: Record<string, number>) {
  // Prometheus text format: one "# TYPE" line and one sample per metric.
  const lines = Object.entries(metrics).map(
    ([k, v]) => `# TYPE ${k} gauge\n${k} ${v}`,
  );
  lines.push(
    `# TYPE checker_last_run_info gauge\nchecker_last_run_info{run_id="${RUN_ID || 'all'}"} 1`,
  );
  const text = lines.join('\n') + '\n';
  try {
    // PUT replaces the previous run's values for job="checker".
    const res = await fetch(`${PUSHGATEWAY_URL}/metrics/job/checker`, {
      method: 'PUT',
      body: text,
    });
    if (!res.ok) throw new Error(`HTTP ${res.status}: ${await res.text()}`);
    console.log(`\nPushed to ${PUSHGATEWAY_URL} (Grafana: "Checker" row).`);
  } catch (e) {
    console.log(
      `\nCould not push to the Pushgateway (${(e as Error).message}). Run make obs-up to see results in Grafana.`,
    );
  }
}

async function main() {
  console.log(
    `checker: scope ${RUN_ID ? `run ${RUN_ID}` : 'ALL conversations'}`,
  );
  const [rows, { byId, total }] = await Promise.all([loadRows(), loadEvents()]);

  const ids = new Set([...rows.keys(), ...byId.keys()]);
  const verdicts = [...ids].map((id) =>
    judge(id, rows.get(id), byId.get(id) ?? []),
  );
  const diverged = verdicts.filter((v) => v.reasons.length > 0);
  const by = (r: Verdict['reasons'][number]) =>
    verdicts.filter((v) => v.reasons.includes(r)).length;
  const sum = (f: (v: Verdict) => number) =>
    verdicts.reduce((n, v) => n + f(v), 0);
  const having = (f: (v: Verdict) => number) =>
    verdicts.filter((v) => f(v) > 0).length;
  const kind = (k: Verdict['mismatchKind']) =>
    verdicts.filter((v) => v.mismatchKind === k).length;

  const n = ids.size;
  const summary = {
    runId: RUN_ID || 'all',
    rowsRead: rows.size,
    eventsRead: total,
    checked: n,
    diverged: diverged.length,
    missingRow: by('missing-row'),
    missingEvents: by('missing-events'),
    snapshotMismatch: by('snapshot-mismatch'),
    finalStateNotLast: kind('final-state-not-last'),
    finalStateUnpublished: kind('final-state-unpublished'),
    typedDivergence: by('typed-divergence'),
    brokenChainConversations: having((v) => v.brokenChainEvents),
    brokenChainEvents: sum((v) => v.brokenChainEvents),
    lostUpdateConversations: having((v) => v.lostUpdateEvents),
    lostUpdateEvents: sum((v) => v.lostUpdateEvents),
    outOfOrderConversations: having((v) => v.outOfOrderEvents),
    outOfOrderEvents: sum((v) => v.outOfOrderEvents),
  };
  const s = summary;

  console.log(
    `\nRead ${s.rowsRead} rows from Postgres, ${s.eventsRead} events from Kafka.`,
  );
  console.log(`Conversations seen (in either place): ${n}\n`);
  console.log(
    `  DIVERGED                  ${s.diverged} of ${n}  (${pct(s.diverged, n)})`,
  );
  console.log(
    `    missing-row             ${s.missingRow}   phantom create: events, no row`,
  );
  console.log(
    `    missing-events          ${s.missingEvents}   row, but no event ever published (lost create)`,
  );
  console.log(
    `    snapshot-mismatch       ${s.snapshotMismatch}   last event's state != row, of which:`,
  );
  console.log(
    `      final-state-not-last    ${s.finalStateNotLast}   row's state was published, then something else (phantom / reorder)`,
  );
  console.log(
    `      final-state-unpublished ${s.finalStateUnpublished}   row's state never published (lost event)`,
  );
  console.log(
    `    typed-divergence        ${s.typedDivergence}   a by-type consumer ends != row`,
  );
  console.log(`\n  Evidence in the event log:`);
  console.log(
    `    lost updates            ${s.lostUpdateEvents} events in ${s.lostUpdateConversations} conversations  (wrote back a value another write changed)`,
  );
  console.log(
    `    out of order            ${s.outOfOrderEvents} events in ${s.outOfOrderConversations} conversations  (event before the one it was based on)`,
  );
  console.log(
    `    broken chain            ${s.brokenChainEvents} events in ${s.brokenChainConversations} conversations  (before != previous after)`,
  );

  const examples = diverged.slice(0, Number(args.examples));
  if (examples.length) {
    console.log(`\nExamples:`);
    for (const v of examples) console.log(explain(v));
  }

  if (args.out) {
    writeFileSync(args.out, JSON.stringify(summary, null, 2) + '\n');
    console.log(`\nWrote ${args.out}`);
  }

  await push({
    checker_conversations_checked: n,
    checker_conversations_diverged: s.diverged,
    checker_missing_rows: s.missingRow,
    checker_missing_events: s.missingEvents,
    checker_snapshot_mismatch: s.snapshotMismatch,
    checker_final_state_not_last: s.finalStateNotLast,
    checker_final_state_unpublished: s.finalStateUnpublished,
    checker_typed_divergence: s.typedDivergence,
    checker_broken_chain_conversations: s.brokenChainConversations,
    checker_broken_chain_events: s.brokenChainEvents,
    checker_lost_update_conversations: s.lostUpdateConversations,
    checker_lost_update_events: s.lostUpdateEvents,
    checker_out_of_order_conversations: s.outOfOrderConversations,
    checker_out_of_order_events: s.outOfOrderEvents,
    checker_rows_read: s.rowsRead,
    checker_events_read: s.eventsRead,
    checker_last_run_timestamp_seconds: Math.floor(Date.now() / 1000),
  });
}

await main();

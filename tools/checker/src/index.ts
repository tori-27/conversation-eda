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
 * plus "broken chain" evidence: an event whose `before` is not the previous `after`.
 *
 * Usage: make checker [RUN_ID=<id printed by chaos>]
 * Pushes the summary to the Prometheus Pushgateway, so Grafana shows it.
 */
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
    `  ${v.id}  [${v.reasons.join(', ')}]`,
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
  const chainConvs = verdicts.filter((v) => v.brokenChainEvents > 0).length;
  const chainEvents = verdicts.reduce((n, v) => n + v.brokenChainEvents, 0);

  const n = ids.size;
  console.log(
    `\nRead ${rows.size} rows from Postgres, ${total} events from Kafka.`,
  );
  console.log(`Conversations seen (in either place): ${n}\n`);
  console.log(
    `  DIVERGED                ${diverged.length} of ${n}  (${pct(diverged.length, n)})`,
  );
  console.log(
    `    missing-row           ${by('missing-row')}   phantom create: events, no row`,
  );
  console.log(
    `    missing-events        ${by('missing-events')}   row, but no event ever published`,
  );
  console.log(
    `    snapshot-mismatch     ${by('snapshot-mismatch')}   last event's state != row`,
  );
  console.log(
    `    typed-divergence      ${by('typed-divergence')}   a by-type consumer ends != row`,
  );
  console.log(
    `  broken event chain      ${chainConvs} conversations, ${chainEvents} events  (before != previous after)`,
  );

  const examples = diverged.slice(0, Number(args.examples));
  if (examples.length) {
    console.log(`\nExamples:`);
    for (const v of examples) console.log(explain(v));
  }

  await push({
    checker_conversations_checked: n,
    checker_conversations_diverged: diverged.length,
    checker_missing_rows: by('missing-row'),
    checker_missing_events: by('missing-events'),
    checker_snapshot_mismatch: by('snapshot-mismatch'),
    checker_typed_divergence: by('typed-divergence'),
    checker_broken_chain_conversations: chainConvs,
    checker_broken_chain_events: chainEvents,
    checker_rows_read: rows.size,
    checker_events_read: total,
    checker_last_run_timestamp_seconds: Math.floor(Date.now() / 1000),
  });
}

await main();

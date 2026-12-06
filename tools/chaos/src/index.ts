/**
 * chaos: a repeatable load generator that drives the real HTTP API the way
 * concurrent agents would.
 *
 * 1. Creates N conversations (customerId = chaos-<runId>-<i>).
 * 2. For each one, runs R rounds. In every round W "agents" act at the same time:
 *    each does GET, changes ONE field (its intent), and sends the full object back
 *    with PUT. That is the client-side read-modify-write that loses updates.
 * 3. Prints a summary and the checker command for this run.
 *
 * The seed fixes every random choice (which field, which value). Thread timing still
 * varies, so two runs with the same seed are similar, not identical.
 */
import { parseArgs } from 'node:util';
import { setTimeout as sleep } from 'node:timers/promises';

const { values: args } = parseArgs({
  options: {
    api: {
      type: 'string',
      default: process.env.API_URL ?? 'http://localhost:3000',
    },
    conversations: { type: 'string', default: '200' },
    rounds: { type: 'string', default: '3' },
    writers: { type: 'string', default: '2' },
    concurrency: { type: 'string', default: '20' },
    'think-ms': { type: 'string', default: '0' },
    seed: { type: 'string', default: String(Date.now() % 1_000_000) },
  },
});

const API = args.api.replace(/\/$/, '');
const N = Number(args.conversations);
const ROUNDS = Number(args.rounds);
const WRITERS = Number(args.writers);
const CONCURRENCY = Number(args.concurrency);
const THINK_MS = Number(args['think-ms']);
const SEED = Number(args.seed);
const RUN_ID = `${SEED}-${Date.now().toString(36)}`;

type Status = 'OPEN' | 'WAITING' | 'SOLVED' | 'CLOSED';
interface Conversation {
  id: string;
  customerId: string;
  channel: string;
  status: Status;
  agentId: string | null;
  queue: string | null;
}

// Small deterministic PRNG (mulberry32), so a seed reproduces the same choices.
function rng(seed: number) {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
const pick = <T>(rand: () => number, xs: readonly T[]): T =>
  xs[Math.floor(rand() * xs.length)]!;

const AGENTS = ['a1', 'a2', 'a3', 'a4', 'a5', null] as const;
const QUEUES = ['billing', 'support', 'vip', null] as const;
const STATUSES = ['OPEN', 'WAITING', 'SOLVED'] as const;

// One intent = one field changed, like a real agent clicking one button.
function applyIntent(c: Conversation, rand: () => number): Conversation {
  switch (pick(rand, ['assign', 'status', 'queue'] as const)) {
    case 'assign':
      return { ...c, agentId: pick(rand, AGENTS) };
    case 'status':
      return { ...c, status: pick(rand, STATUSES) };
    case 'queue':
      return { ...c, queue: pick(rand, QUEUES) };
  }
}

const stats = {
  create: new Map<string, number>(),
  get: new Map<string, number>(),
  put: new Map<string, number>(),
};
const count = (m: Map<string, number>, code: number | string) =>
  m.set(String(code), (m.get(String(code)) ?? 0) + 1);

async function http(method: string, path: string, body?: unknown) {
  const res = await fetch(`${API}${path}`, {
    method,
    headers: body ? { 'content-type': 'application/json' } : undefined,
    body: body ? JSON.stringify(body) : undefined,
  });
  const text = await res.text();
  return {
    status: res.status,
    json: text ? (JSON.parse(text) as unknown) : null,
  };
}

async function create(i: number): Promise<string | null> {
  const res = await http('POST', '/conversations', {
    customerId: `chaos-${RUN_ID}-${i}`,
    channel: 'chat',
  });
  count(stats.create, res.status);
  return res.status === 201 ? (res.json as Conversation).id : null;
}

async function writer(id: string, rand: () => number) {
  const got = await http('GET', `/conversations/${id}`);
  count(stats.get, got.status);
  if (got.status !== 200) return;
  if (THINK_MS > 0) await sleep(rand() * THINK_MS);
  const { customerId, channel, status, agentId, queue } = applyIntent(
    got.json as Conversation,
    rand,
  );
  const put = await http('PUT', `/conversations/${id}`, {
    customerId,
    channel,
    status,
    agentId,
    queue,
  });
  count(stats.put, put.status);
}

async function scenario(i: number) {
  const id = await create(i);
  if (!id) return;
  // A separate PRNG per conversation keeps choices stable regardless of scheduling.
  const rand = rng(SEED * 1_000_003 + i);
  for (let r = 0; r < ROUNDS; r++) {
    await Promise.all(Array.from({ length: WRITERS }, () => writer(id, rand)));
  }
}

async function pool(
  n: number,
  limit: number,
  task: (i: number) => Promise<void>,
) {
  let next = 0;
  let done = 0;
  const worker = async () => {
    while (next < n) {
      const i = next++;
      await task(i);
      done++;
      if (done % 50 === 0 || done === n)
        process.stdout.write(`  ${done}/${n}\n`);
    }
  };
  await Promise.all(Array.from({ length: Math.min(limit, n) }, worker));
}

const fmt = (m: Map<string, number>) =>
  [...m.entries()]
    .sort()
    .map(([k, v]) => `${k}×${v}`)
    .join('  ') || '-';

async function main() {
  try {
    await fetch(`${API}/health`);
  } catch {
    console.error(`Cannot reach ${API}. Start the service first: make dev`);
    process.exit(1);
  }

  console.log(
    `chaos run ${RUN_ID}: ${N} conversations, ${ROUNDS} rounds × ${WRITERS} concurrent writers, ` +
      `concurrency ${CONCURRENCY}, think ${THINK_MS}ms, seed ${SEED}`,
  );
  const started = Date.now();
  await pool(N, CONCURRENCY, scenario);
  const secs = ((Date.now() - started) / 1000).toFixed(1);

  console.log(`\nDone in ${secs}s`);
  console.log(`  POST /conversations       ${fmt(stats.create)}`);
  console.log(`  GET  /conversations/:id   ${fmt(stats.get)}`);
  console.log(`  PUT  /conversations/:id   ${fmt(stats.put)}`);
  console.log(`\nVerify this run:\n  make checker RUN_ID=${RUN_ID}`);
}

await main();

import { Inject, Injectable, NotFoundException } from '@nestjs/common';
import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import type pg from 'pg';
import { APP_CONFIG } from '../../config/config.module.js';
import type { AppConfig } from '../../config/env.js';
import { PG_POOL } from '../../infrastructure/database/database.module.js';
import { KafkaProducerService } from '../../infrastructure/kafka/kafka-producer.service.js';
import { MetricsService } from '../../infrastructure/metrics/metrics.service.js';
import type { ConversationStatus } from '../domain/conversation-status.js';
import type {
  ConversationDto,
  CreateConversationDto,
} from '../infrastructure/http/conversation.dto.js';

interface ConversationRow {
  id: string;
  customer_id: string;
  channel: string;
  status: ConversationStatus;
  agent_id: string | null;
  queue: string | null;
  updated_at: Date;
}

export interface Conversation {
  id: string;
  customerId: string;
  channel: string;
  status: ConversationStatus;
  agentId: string | null;
  queue: string | null;
  updatedAt: string;
}

const toConversation = (r: ConversationRow): Conversation => ({
  id: r.id,
  customerId: r.customer_id,
  channel: r.channel,
  status: r.status,
  agentId: r.agent_id,
  queue: r.queue,
  updatedAt: r.updated_at.toISOString(),
});

/**
 * Phase 1: deliberately naive CRUD.
 * Known bugs (on purpose, see README roadmap):
 *  1. Lost update: SELECT without FOR UPDATE + RACE_DELAY_MS widens the race window.
 *  2. Dual write: the event is sent to Kafka before COMMIT, so FAIL_RATE can leave
 *     an event in Kafka for a change that never reached the database.
 *  3. The event type is guessed by diffing rows ("the client works with events").
 */
@Injectable()
export class ConversationsService {
  constructor(
    @Inject(PG_POOL) private readonly pool: pg.Pool,
    @Inject(APP_CONFIG) private readonly config: AppConfig,
    private readonly producer: KafkaProducerService,
    private readonly metrics: MetricsService,
  ) {
    // Start every series at 0, so increase() in Prometheus sees the first event too.
    for (const type of EVENT_TYPES) {
      metrics.eventsPublished.inc({ type }, 0);
      metrics.phantomEvents.inc({ type }, 0);
    }
    for (const op of ['create', 'update'] as const) {
      for (const outcome of ['commit', 'rollback'] as const) {
        metrics.transactions.inc({ op, outcome }, 0);
      }
    }
  }

  async create(body: CreateConversationDto): Promise<Conversation> {
    const id = randomUUID();
    return this.inTransaction('create', async (client, published) => {
      const {
        rows: [row],
      } = await client.query<ConversationRow>(
        `INSERT INTO conversations (id, customer_id, channel, status, agent_id, queue)
         VALUES ($1, $2, $3, $4, $5, $6)
         RETURNING *`,
        [
          id,
          body.customerId,
          body.channel,
          body.status,
          body.agentId,
          body.queue,
        ],
      );
      const after = toConversation(row!);
      await this.publish(published, id, {
        type: 'ConversationOpened',
        conversationId: id,
        after,
      });
      this.maybeFail();
      return after;
    });
  }

  async get(id: string): Promise<Conversation> {
    const {
      rows: [row],
    } = await this.pool.query<ConversationRow>(
      'SELECT * FROM conversations WHERE id = $1',
      [id],
    );
    if (!row) throw new NotFoundException(`Conversation ${id} not found`);
    return toConversation(row);
  }

  async update(id: string, body: ConversationDto): Promise<Conversation> {
    return this.inTransaction('update', async (client, published) => {
      const {
        rows: [beforeRow],
      } = await client.query<ConversationRow>(
        'SELECT * FROM conversations WHERE id = $1',
        [id],
      );
      if (!beforeRow)
        throw new NotFoundException(`Conversation ${id} not found`);

      await sleep(this.config.RACE_DELAY_MS); // bug 1: wider race window

      // Observation probe only, it does not prevent the bug: lock the row and check
      // whether someone committed a change since our SELECT. If so, the UPDATE below
      // overwrites a write we never saw. Our UPDATE would take this lock anyway.
      const {
        rows: [current],
      } = await client.query<Pick<ConversationRow, 'updated_at'>>(
        'SELECT updated_at FROM conversations WHERE id = $1 FOR UPDATE',
        [id],
      );
      if (
        current &&
        current.updated_at.getTime() !== beforeRow.updated_at.getTime()
      ) {
        this.metrics.lostUpdates.inc();
      }

      const {
        rows: [afterRow],
      } = await client.query<ConversationRow>(
        `UPDATE conversations
         SET customer_id = $2, channel = $3, status = $4, agent_id = $5, queue = $6,
             updated_at = now()
         WHERE id = $1
         RETURNING *`,
        [
          id,
          body.customerId,
          body.channel,
          body.status,
          body.agentId,
          body.queue,
        ],
      );
      const before = toConversation(beforeRow);
      const after = toConversation(afterRow!);

      await this.publish(published, id, {
        type: guessEventType(before, after), // bug 3
        conversationId: id,
        before,
        after,
      });
      this.maybeFail(); // bug 2: event is out, commit is not
      return after;
    });
  }

  private async publish(
    published: string[],
    key: string,
    event: { type: string } & Record<string, unknown>,
  ) {
    const jitter = Math.random() * this.config.PUBLISH_JITTER_MS;
    if (jitter > 0) await sleep(jitter);
    await this.producer.publish(this.config.KAFKA_TOPIC, key, {
      ...event,
      occurredAt: new Date().toISOString(),
    });
    published.push(event.type);
    this.metrics.eventsPublished.inc({ type: event.type });
  }

  private maybeFail() {
    if (Math.random() < this.config.FAIL_RATE) throw new Error('boom');
  }

  /**
   * `published` collects the types of events sent to Kafka inside this transaction.
   * If the transaction then rolls back, those events are phantoms (bug 2).
   */
  private async inTransaction<T>(
    op: 'create' | 'update',
    fn: (client: pg.PoolClient, published: string[]) => Promise<T>,
  ): Promise<T> {
    const client = await this.pool.connect();
    const published: string[] = [];
    try {
      await client.query('BEGIN');
      const result = await fn(client, published);
      await client.query('COMMIT');
      this.metrics.transactions.inc({ op, outcome: 'commit' });
      return result;
    } catch (e) {
      await client.query('ROLLBACK');
      this.metrics.transactions.inc({ op, outcome: 'rollback' });
      for (const type of published) this.metrics.phantomEvents.inc({ type });
      throw e;
    } finally {
      client.release();
    }
  }
}

const EVENT_TYPES = [
  'ConversationOpened',
  'ConversationSolved',
  'ConversationClosed',
  'ConversationReopened',
  'ConversationWaiting',
  'ConversationAssigned',
  'ConversationRequeued',
  'ConversationUpdated',
] as const;

function guessEventType(before: Conversation, after: Conversation): string {
  if (before.status !== after.status) {
    switch (after.status) {
      case 'SOLVED':
        return 'ConversationSolved';
      case 'CLOSED':
        return 'ConversationClosed';
      case 'OPEN':
        return 'ConversationReopened';
      case 'WAITING':
        return 'ConversationWaiting';
    }
  }
  if (before.agentId !== after.agentId) return 'ConversationAssigned';
  if (before.queue !== after.queue) return 'ConversationRequeued';
  return 'ConversationUpdated';
}

import { Inject, Injectable } from '@nestjs/common';
import {
  Counter,
  Gauge,
  Histogram,
  Registry,
  collectDefaultMetrics,
} from 'prom-client';
import { APP_CONFIG } from '../../config/config.module.js';
import type { AppConfig } from '../../config/env.js';

/**
 * Prometheus metrics for the service. Scraped from GET /metrics.
 * Counters reset on restart; use increase()/rate() in PromQL, they handle resets.
 */
@Injectable()
export class MetricsService {
  readonly registry = new Registry();

  readonly httpRequests = new Counter({
    name: 'http_requests_total',
    help: 'HTTP requests by method, route and status code',
    labelNames: ['method', 'route', 'status'] as const,
    registers: [this.registry],
  });

  readonly httpDuration = new Histogram({
    name: 'http_request_duration_seconds',
    help: 'HTTP request duration',
    labelNames: ['method', 'route'] as const,
    buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10],
    registers: [this.registry],
  });

  readonly eventsPublished = new Counter({
    name: 'conversations_events_published_total',
    help: 'Events sent to Kafka, by event type',
    labelNames: ['type'] as const,
    registers: [this.registry],
  });

  readonly transactions = new Counter({
    name: 'conversations_transactions_total',
    help: 'DB transactions by operation and outcome (commit | rollback)',
    labelNames: ['op', 'outcome'] as const,
    registers: [this.registry],
  });

  // Bug 2 (dual write): an event reached Kafka, then the transaction rolled back.
  readonly phantomEvents = new Counter({
    name: 'conversations_phantom_events_total',
    help: 'Events published to Kafka whose DB transaction was rolled back',
    labelNames: ['type'] as const,
    registers: [this.registry],
  });

  // Bug 1 (lost update): the row changed between our SELECT and our UPDATE,
  // so our UPDATE overwrote a write we never saw.
  readonly lostUpdates = new Counter({
    name: 'conversations_lost_updates_total',
    help: 'PUTs that overwrote a concurrent write they had not read',
    registers: [this.registry],
  });

  // PUBLISH_MODE=after_commit: the transaction committed, then the "process crashed"
  // before the event was sent. The change exists in the DB, Kafka never hears of it.
  readonly lostEvents = new Counter({
    name: 'conversations_lost_events_total',
    help: 'Events of committed transactions that were never published',
    labelNames: ['type'] as const,
    registers: [this.registry],
  });

  constructor(@Inject(APP_CONFIG) config: AppConfig) {
    collectDefaultMetrics({ register: this.registry });

    // Expose the fault-injection knobs, so a dashboard shows which experiment ran.
    const chaos = new Gauge({
      name: 'conversations_chaos_config',
      help: 'Fault-injection settings the service was started with',
      labelNames: ['knob'] as const,
      registers: [this.registry],
    });
    chaos.set({ knob: 'RACE_DELAY_MS' }, config.RACE_DELAY_MS);
    chaos.set({ knob: 'FAIL_RATE' }, config.FAIL_RATE);
    chaos.set({ knob: 'PUBLISH_JITTER_MS' }, config.PUBLISH_JITTER_MS);
    // 0 = before_commit, 1 = after_commit
    chaos.set(
      { knob: 'PUBLISH_AFTER_COMMIT' },
      config.PUBLISH_MODE === 'after_commit' ? 1 : 0,
    );
  }
}

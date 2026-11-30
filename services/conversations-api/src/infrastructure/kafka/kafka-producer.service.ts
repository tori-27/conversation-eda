import {
  Inject,
  Injectable,
  OnModuleInit,
  OnModuleDestroy,
} from '@nestjs/common';
import { KafkaJS } from '@confluentinc/kafka-javascript';
import { APP_CONFIG } from '../../config/config.module.js';
import type { AppConfig } from '../../config/env.js';

@Injectable()
export class KafkaProducerService implements OnModuleInit, OnModuleDestroy {
  private readonly kafka: KafkaJS.Kafka;
  private readonly producer: KafkaJS.Producer;

  constructor(@Inject(APP_CONFIG) config: AppConfig) {
    this.kafka = new KafkaJS.Kafka({
      kafkaJS: {
        clientId: 'conversations-service',
        brokers: config.KAFKA_BROKERS.split(',').map((b) => b.trim()),
      },
    });
    this.producer = this.kafka.producer({
      kafkaJS: {
        idempotent: true, // no duplicates on retry
        acks: -1,
      },
    });
  }

  async onModuleInit() {
    await this.producer.connect();
  }

  async onModuleDestroy() {
    await this.producer.disconnect();
  }

  async publish(
    topic: string,
    key: string,
    value: unknown,
    headers?: Record<string, string>,
  ) {
    return this.producer.send({
      topic,
      messages: [{ key, value: JSON.stringify(value), headers }],
    });
  }
}

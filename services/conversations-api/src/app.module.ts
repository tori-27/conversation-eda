import { DynamicModule, Module } from '@nestjs/common';
import { ConfigModule } from './config/config.module.js';
import type { AppConfig } from './config/env.js';
import { ConversationsModule } from './conversations/conversations.module.js';
import { HealthController } from './health/health.controller.js';
import { DatabaseModule } from './infrastructure/database/database.module.js';
import { KafkaModule } from './infrastructure/kafka/kafka.module.js';
import { MetricsModule } from './infrastructure/metrics/metrics.module.js';

@Module({})
export class AppModule {
  static forRoot(config: AppConfig): DynamicModule {
    return {
      module: AppModule,
      imports: [
        ConfigModule.forRoot(config),
        DatabaseModule,
        KafkaModule,
        MetricsModule,
        ConversationsModule,
      ],
      controllers: [HealthController],
    };
  }
}

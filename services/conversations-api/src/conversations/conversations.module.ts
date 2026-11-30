import { Module } from '@nestjs/common';
import { KafkaModule } from '../infrastructure/kafka/kafka.module.js';
import { ConversationsService } from './application/conversations.service.js';
import { ConversationsController } from './infrastructure/http/conversations.controller.js';

@Module({
  imports: [KafkaModule],
  controllers: [ConversationsController],
  providers: [ConversationsService],
})
export class ConversationsModule {}

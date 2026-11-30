import { Body, Controller, Get, Param, Post, Put } from '@nestjs/common';
import {
  type Conversation,
  ConversationsService,
} from '../../application/conversations.service.js';
import {
  type ConversationDto,
  type CreateConversationDto,
  createConversationSchema,
  replaceConversationSchema,
} from './conversation.dto.js';
import { ZodValidationPipe } from './zod-validation.pipe.js';

@Controller('conversations')
export class ConversationsController {
  constructor(private readonly conversations: ConversationsService) {}

  @Post()
  create(
    @Body(new ZodValidationPipe(createConversationSchema))
    body: CreateConversationDto,
  ): Promise<Conversation> {
    return this.conversations.create(body);
  }

  @Get(':id')
  get(@Param('id') id: string): Promise<Conversation> {
    return this.conversations.get(id);
  }

  @Put(':id')
  replace(
    @Param('id') id: string,
    @Body(new ZodValidationPipe(replaceConversationSchema))
    body: ConversationDto,
  ): Promise<Conversation> {
    return this.conversations.update(id, body);
  }
}

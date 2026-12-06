import { KafkaJS } from '@confluentinc/kafka-javascript';

export interface RawEvent {
  partition: number;
  offset: number;
  key: string | null;
  value: string;
}

/**
 * Reads the whole topic, from the first offset to the current end, then stops.
 * Uses a throwaway consumer group that commits nothing and is deleted afterwards.
 */
export async function readTopic(
  brokers: string[],
  topic: string,
  timeoutMs = 60_000,
): Promise<RawEvent[]> {
  const kafka = new KafkaJS.Kafka({
    kafkaJS: { clientId: 'checker', brokers, logLevel: KafkaJS.logLevel.ERROR },
  });

  const admin = kafka.admin();
  await admin.connect();
  // high = offset the NEXT message will get, so the last existing one is high - 1.
  const offsets = await admin.fetchTopicOffsets(topic);
  const remaining = new Map<number, number>();
  for (const p of offsets) {
    const low = Number(p.low);
    const high = Number(p.high);
    if (high > low) remaining.set(p.partition, high - 1);
  }

  const events: RawEvent[] = [];
  const groupId = `checker-${Date.now()}`;

  if (remaining.size > 0) {
    const consumer = kafka.consumer({
      kafkaJS: { groupId, fromBeginning: true, autoCommit: false },
    });
    await consumer.connect();
    await consumer.subscribe({ topics: [topic] });

    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(
        () =>
          reject(
            new Error(
              `Timed out after ${timeoutMs}ms reading ${topic}; partitions left: ${[...remaining.keys()].join(',')}`,
            ),
          ),
        timeoutMs,
      );
      consumer
        .run({
          eachMessage: ({ partition, message }) => {
            const offset = Number(message.offset);
            const last = remaining.get(partition);
            if (last === undefined || offset > last) return Promise.resolve(); // arrived after we started
            events.push({
              partition,
              offset,
              key: message.key?.toString() ?? null,
              value: message.value?.toString() ?? '',
            });
            if (offset === last) remaining.delete(partition);
            if (remaining.size === 0) {
              clearTimeout(timer);
              resolve();
            }
            return Promise.resolve();
          },
        })
        .catch(reject);
    });

    await consumer.disconnect();
    await admin.deleteGroups([groupId]).catch(() => undefined);
  }

  await admin.disconnect();
  return events;
}

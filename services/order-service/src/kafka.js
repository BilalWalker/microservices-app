'use strict';

/**
 * Kafka producer — Order Service publishes domain events after each state change.
 *
 * Key concepts to study:
 *  - Message key (orderId) ensures all events for an order go to the same partition,
 *    preserving order for that entity.
 *  - Topics are named after the event, not the consumer. Notification Service
 *    subscribes to 'order.confirmed'; Order Service doesn't know or care who listens.
 *  - acks: 'all' means the leader waits for all in-sync replicas to confirm before
 *    acknowledging — strongest durability guarantee in Kafka.
 */

const { Kafka, Partitioners } = require('kafkajs');
const pino = require('pino');

const logger = pino({ level: 'info' });

const kafka = new Kafka({
  clientId: 'order-service',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
  // Exponential backoff retry — essential for startup sequencing
  retry: {
    initialRetryTime: 3000,
    retries: 10,
  },
});

const producer = kafka.producer({
  createPartitioner: Partitioners.LegacyPartitioner,
});

let isConnected = false;

const connect = async () => {
  await producer.connect();
  isConnected = true;
  logger.info('Kafka producer connected');
};

/**
 * Publishes an order event.
 * This is intentionally fire-and-forget from the caller's perspective —
 * a Kafka publish failure must NEVER block or roll back the order.
 * Worst case: the notification is lost. Orders must still complete.
 */
const publishEvent = async (topic, event) => {
  if (!isConnected) {
    logger.warn({ topic }, 'Kafka not connected — event dropped');
    return;
  }

  await producer.send({
    topic,
    messages: [
      {
        key: event.orderId,           // Partition by orderId for ordering guarantees
        value: JSON.stringify(event),
        headers: {
          'event-type': topic,
          'source-service': 'order-service',
          'timestamp': new Date().toISOString(),
        },
      },
    ],
    acks: -1, // -1 = 'all' replicas must acknowledge
  });

  logger.info({ topic, orderId: event.orderId }, 'Event published to Kafka');
};

const disconnect = async () => {
  if (isConnected) {
    await producer.disconnect();
    isConnected = false;
    logger.info('Kafka producer disconnected');
  }
};

module.exports = { connect, publishEvent, disconnect };

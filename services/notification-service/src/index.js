'use strict';

require('./tracer'); // Must be first

/**
 * Notification Service is a pure Kafka consumer — it has no HTTP server,
 * no database, no synchronous dependencies. It simply reacts to events.
 *
 * Key concepts to study:
 *
 *  Consumer Groups: multiple instances of this service can run with the same
 *  groupId. Kafka distributes partitions across them so each message is
 *  processed by exactly one instance. This is how you scale consumers.
 *
 *  At-least-once delivery: if this service crashes after processing a message
 *  but before committing the offset, Kafka will re-deliver it on restart.
 *  Your handler must be idempotent (safe to run twice with the same event).
 *
 *  fromBeginning: false — we only process events published after startup.
 *  Set to true if you want to replay the entire topic history on new deployments.
 */

const { Kafka } = require('kafkajs');
const pino = require('pino');

const logger = pino({ level: process.env.LOG_LEVEL || 'info' });

const kafka = new Kafka({
  clientId: 'notification-service',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
  retry: {
    initialRetryTime: 5000,
    retries: 15, // Generous retries — Kafka may not be ready immediately at startup
  },
});

const consumer = kafka.consumer({
  groupId: process.env.KAFKA_GROUP_ID || 'notification-group',
  // Heartbeat interval: how often the consumer tells Kafka it's still alive
  heartbeatInterval: 3000,
  // Session timeout: if Kafka doesn't hear a heartbeat in this window,
  // it considers the consumer dead and triggers a rebalance
  sessionTimeout: 30000,
});

// ── Notification dispatchers ──────────────────────────────────────────────────
// In production, replace these with calls to SendGrid, AWS SES, Twilio, etc.

const sendEmail = ({ to, subject, body }) => {
  logger.info({ to, subject, body }, '[EMAIL] Dispatching notification');
  // e.g. await sendgrid.send({ to, subject, html: body })
};

const sendPush = ({ userId, title, message }) => {
  logger.info({ userId, title, message }, '[PUSH] Dispatching push notification');
  // e.g. await firebase.messaging().send(...)
};

// ── Event handlers ────────────────────────────────────────────────────────────

const handlers = {
  'order.confirmed': (event) => {
    sendEmail({
      to: `${event.customerId}@example.com`,
      subject: `Order Confirmed — #${event.orderId.slice(0, 8).toUpperCase()}`,
      body: `Your order of ${event.quantity}x ${event.productId} has been confirmed. Total: $${event.totalAmount}.`,
    });
    sendPush({
      userId: event.customerId,
      title: 'Order Confirmed ✓',
      message: `${event.quantity}x ${event.productId} is on its way!`,
    });
  },

  'order.failed': (event) => {
    sendEmail({
      to: `${event.customerId}@example.com`,
      subject: `Order Failed — #${event.orderId.slice(0, 8).toUpperCase()}`,
      body: `We could not process your order for ${event.quantity}x ${event.productId}. You have not been charged.`,
    });
  },
};

// ── Consumer loop ─────────────────────────────────────────────────────────────

const start = async () => {
  await consumer.connect();
  logger.info('Kafka consumer connected');

  await consumer.subscribe({
    topics: ['order.confirmed', 'order.failed'],
    fromBeginning: false,
  });

  await consumer.run({
    // autoCommit: true (default) — offset committed automatically after eachMessage resolves.
    // For stricter guarantees use autoCommit: false and commit manually after side effects.
    eachMessage: async ({ topic, partition, message }) => {
      const rawValue = message.value?.toString();

      if (!rawValue) {
        logger.warn({ topic, partition }, 'Received message with empty payload — skipping');
        return;
      }

      let event;
      try {
        event = JSON.parse(rawValue);
      } catch (parseErr) {
        // A malformed message will never succeed — log and skip rather than blocking the partition
        logger.error({ parseErr, rawValue }, 'Failed to parse message — skipping');
        return;
      }

      logger.info(
        { topic, partition, offset: message.offset.toString(), orderId: event.orderId },
        'Processing event'
      );

      const handler = handlers[topic];
      if (!handler) {
        logger.warn({ topic }, 'No handler registered for topic — skipping');
        return;
      }

      try {
        handler(event);
      } catch (handlerErr) {
        // Log the error but don't re-throw — re-throwing here crashes the consumer.
        // In production, push to a Dead Letter Topic (DLT) instead.
        logger.error({ handlerErr, topic, orderId: event.orderId }, 'Handler threw an error — message skipped');
      }
    },
  });

  logger.info('Notification Service is consuming events');

  // ── Graceful shutdown ───────────────────────────────────────────────────────

  const shutdown = async (signal) => {
    logger.info({ signal }, 'Received shutdown signal');
    // consumer.disconnect() causes KafkaJS to commit offsets and cleanly
    // leave the consumer group, triggering an immediate rebalance.
    await consumer.disconnect();
    logger.info('Notification Service shut down cleanly');
    process.exit(0);
  };

  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));
};

start().catch((err) => {
  logger.error({ err }, 'Fatal: failed to start Notification Service');
  process.exit(1);
});

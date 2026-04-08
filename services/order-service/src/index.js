'use strict';

require('./tracer'); // Must be first

const express = require('express');
const pinoHttp = require('pino-http');
const pino = require('pino');
const db = require('./db');
const kafka = require('./kafka');
const { checkAndReserve } = require('./inventory-client');

const logger = pino({ level: process.env.LOG_LEVEL || 'info' });
const app = express();

app.use(express.json());
app.use(pinoHttp({ logger }));

// ── Health ────────────────────────────────────────────────────────────────────

app.get('/health', (_req, res) => {
  res.json({ status: 'ok', service: 'order-service', ts: new Date().toISOString() });
});

// ── Create Order ──────────────────────────────────────────────────────────────

app.post('/orders', async (req, res) => {
  const { customerId, productId, quantity } = req.body;

  if (!customerId || !productId || !quantity) {
    return res.status(400).json({ error: 'customerId, productId and quantity are required' });
  }

  const qty = parseInt(quantity, 10);
  // Use a placeholder ID for the gRPC call before the DB record exists.
  // In production you'd generate the UUID up-front so it's consistent.
  const tempOrderRef = `${customerId}-${productId}-${Date.now()}`;

  let orderStatus = 'confirmed';
  let failureReason = null;

  // ── Step 1: Reserve inventory (synchronous gRPC call) ─────────────────────
  // We MUST know whether stock is available before writing the order.
  // This is the only synchronous cross-service call in the system.
  try {
    const inventoryResult = await checkAndReserve({
      productId,
      quantity: qty,
      orderId: tempOrderRef,
    });

    if (!inventoryResult.success) {
      orderStatus = 'failed';
      failureReason = inventoryResult.message;
      logger.warn({ productId, qty, reason: failureReason }, 'Inventory reservation failed');
    }
  } catch (grpcErr) {
    // Inventory service is down — fail the order gracefully instead of crashing
    orderStatus = 'failed';
    failureReason = 'Inventory service unavailable';
    logger.error({ grpcErr }, 'gRPC call to inventory service failed');
  }

  // ── Step 2: Persist the order ─────────────────────────────────────────────
  // The order is recorded regardless of success/failure — it's an audit trail.
  let order;
  try {
    order = await db.createOrder({
      customerId,
      productId,
      quantity: qty,
      status: orderStatus,
      totalAmount: qty * 99.99, // Pricing service would provide this in a real system
      failureReason,
    });
  } catch (dbErr) {
    logger.error({ dbErr }, 'Failed to persist order to database');
    return res.status(500).json({ error: 'Failed to save order' });
  }

  // ── Step 3: Publish Kafka event (fire-and-forget) ─────────────────────────
  // We do NOT await this in the request path. Kafka publish failure must not
  // affect the API response — the order is already committed to the DB.
  const topic = orderStatus === 'confirmed' ? 'order.confirmed' : 'order.failed';
  kafka
    .publishEvent(topic, {
      orderId: order.id,
      customerId: order.customer_id,
      productId: order.product_id,
      quantity: order.quantity,
      status: order.status,
      totalAmount: order.total_amount,
      timestamp: new Date().toISOString(),
    })
    .catch((err) => logger.error({ err, orderId: order.id }, 'Failed to publish Kafka event'));

  const httpStatus = orderStatus === 'confirmed' ? 201 : 422;
  return res.status(httpStatus).json(order);
});

// ── Get Order ─────────────────────────────────────────────────────────────────

app.get('/orders/:id', async (req, res) => {
  try {
    const order = await db.getOrderById(req.params.id);
    if (!order) {
      return res.status(404).json({ error: 'Order not found' });
    }
    res.json(order);
  } catch (err) {
    logger.error({ err }, 'Failed to fetch order');
    res.status(500).json({ error: 'Internal server error' });
  }
});

// ── Startup ───────────────────────────────────────────────────────────────────

const start = async () => {
  try {
    await db.initDB();
    await kafka.connect();

    const PORT = process.env.PORT || 3001;
    const server = app.listen(PORT, () => {
      logger.info({ port: PORT }, 'Order Service started');
    });

    const shutdown = async (signal) => {
      logger.info({ signal }, 'Received shutdown signal');
      server.close(async () => {
        await kafka.disconnect();
        await db.closePool();
        logger.info('Order Service shut down cleanly');
        process.exit(0);
      });

      setTimeout(() => {
        logger.error('Forced shutdown after timeout');
        process.exit(1);
      }, 15_000);
    };

    process.on('SIGTERM', () => shutdown('SIGTERM'));
    process.on('SIGINT', () => shutdown('SIGINT'));
  } catch (err) {
    logger.error({ err }, 'Fatal: failed to start Order Service');
    process.exit(1);
  }
};

start();

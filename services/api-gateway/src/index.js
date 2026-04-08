'use strict';

// ⚠ tracer.js MUST be the very first require — it patches Node internals
require('./tracer');

const express = require('express');
const pinoHttp = require('pino-http');
const pino = require('pino');
const jwt = require('jsonwebtoken');
const axios = require('axios');
const { authMiddleware } = require('./middleware/auth');

const logger = pino({ level: process.env.LOG_LEVEL || 'info' });
const app = express();

app.use(express.json());
app.use(pinoHttp({ logger })); // Structured HTTP request logging

const ORDER_SERVICE_URL = process.env.ORDER_SERVICE_URL || 'http://localhost:3001';
const JWT_SECRET = process.env.JWT_SECRET || 'dev_secret';

// ── Health check ─────────────────────────────────────────────────────────────
// Every service exposes /health. Load balancers and Docker use this to decide
// whether to route traffic to the instance.
app.get('/health', (_req, res) => {
  res.json({ status: 'ok', service: 'api-gateway', ts: new Date().toISOString() });
});

// ── Auth ──────────────────────────────────────────────────────────────────────
// In a real system this is a dedicated auth service. We generate a signed JWT
// here so you can test the other endpoints without an external IdP.
app.post('/api/v1/auth/token', (req, res) => {
  const { customerId } = req.body;
  if (!customerId) {
    return res.status(400).json({ error: 'customerId is required' });
  }

  const token = jwt.sign(
    { customerId, role: 'customer' },
    JWT_SECRET,
    { expiresIn: '1h', issuer: 'api-gateway' }
  );

  res.json({ token, expiresIn: '1h' });
});

// ── Orders ────────────────────────────────────────────────────────────────────

// POST /api/v1/orders — create a new order
app.post('/api/v1/orders', authMiddleware, async (req, res) => {
  const { productId, quantity } = req.body;

  if (!productId || !quantity) {
    return res.status(400).json({ error: 'productId and quantity are required' });
  }
  if (!Number.isInteger(quantity) || quantity < 1) {
    return res.status(400).json({ error: 'quantity must be a positive integer' });
  }

  try {
    const { data, status } = await axios.post(`${ORDER_SERVICE_URL}/orders`, {
      customerId: req.user.customerId,
      productId,
      quantity,
    });
    // Forward the exact status code from Order Service (201 confirmed, 422 failed)
    res.status(status).json(data);
  } catch (err) {
    const status = err.response?.status || 500;
    const message = err.response?.data?.error || 'Internal server error';
    logger.error({ err, customerId: req.user.customerId }, 'Order creation failed');
    res.status(status).json({ error: message });
  }
});

// GET /api/v1/orders/:id — fetch order by ID
app.get('/api/v1/orders/:id', authMiddleware, async (req, res) => {
  try {
    const { data } = await axios.get(`${ORDER_SERVICE_URL}/orders/${req.params.id}`);
    res.json(data);
  } catch (err) {
    const status = err.response?.status || 500;
    const message = err.response?.data?.error || 'Internal server error';
    res.status(status).json({ error: message });
  }
});

// ── Server lifecycle ──────────────────────────────────────────────────────────

const PORT = process.env.PORT || 3000;
const server = app.listen(PORT, () => {
  logger.info({ port: PORT }, 'API Gateway started');
});

const shutdown = (signal) => {
  logger.info({ signal }, 'Received shutdown signal');
  // Stop accepting new connections; finish in-flight requests
  server.close(() => {
    logger.info('API Gateway shut down cleanly');
    process.exit(0);
  });

  // Force-kill after 10s if requests are still hanging
  setTimeout(() => {
    logger.error('Forced shutdown after timeout');
    process.exit(1);
  }, 10_000);
};

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));

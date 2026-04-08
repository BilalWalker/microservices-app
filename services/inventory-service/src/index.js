'use strict';

require('./tracer'); // Must be first

const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const http = require('http');
const path = require('path');
const pino = require('pino');
const { seedStock, reserveStock, releaseStock, disconnect } = require('./redis-client');

const logger = pino({ level: process.env.LOG_LEVEL || 'info' });

// ── Proto loading ─────────────────────────────────────────────────────────────
const PROTO_PATH = path.join(__dirname, '../proto/inventory.proto');

const packageDefinition = protoLoader.loadSync(PROTO_PATH, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});

const { inventory: inventoryProto } = grpc.loadPackageDefinition(packageDefinition);

// ── gRPC handlers ─────────────────────────────────────────────────────────────

/**
 * CheckAndReserve: atomically validates and decrements stock.
 * Called synchronously by Order Service before persisting the order.
 */
const checkAndReserve = async (call, callback) => {
  const { product_id, quantity, order_id } = call.request;
  logger.info({ product_id, quantity, order_id }, 'CheckAndReserve request received');

  try {
    const result = await reserveStock(product_id, quantity);
    logger.info({ product_id, quantity, result }, 'CheckAndReserve result');

    callback(null, {
      success: result.success,
      message: result.message,
      remaining_stock: result.remainingStock,
    });
  } catch (err) {
    logger.error({ err, product_id }, 'CheckAndReserve internal error');
    callback({
      code: grpc.status.INTERNAL,
      message: 'Internal inventory error',
    });
  }
};

/**
 * Release: returns stock (used on cancellation/rollback).
 */
const release = async (call, callback) => {
  const { product_id, quantity, order_id } = call.request;
  logger.info({ product_id, quantity, order_id }, 'Release request received');

  try {
    const result = await releaseStock(product_id, quantity);
    callback(null, {
      success: result.success,
      message: result.message,
    });
  } catch (err) {
    logger.error({ err }, 'Release internal error');
    callback({
      code: grpc.status.INTERNAL,
      message: 'Internal inventory error',
    });
  }
};

// ── HTTP health endpoint ──────────────────────────────────────────────────────
// gRPC has its own health checking protocol, but a simple HTTP endpoint is
// easier to configure for Docker and Kubernetes liveness/readiness probes.

const startHealthServer = (port) => {
  const server = http.createServer((req, res) => {
    if (req.url === '/health' && req.method === 'GET') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ status: 'ok', service: 'inventory-service' }));
    } else {
      res.writeHead(404);
      res.end();
    }
  });
  server.listen(port, () => logger.info({ port }, 'Health HTTP server listening'));
  return server;
};

// ── Startup ───────────────────────────────────────────────────────────────────

const start = async () => {
  await seedStock();

  const grpcServer = new grpc.Server({
    'grpc.max_receive_message_length': 1024 * 1024 * 4, // 4 MB
    'grpc.max_send_message_length':    1024 * 1024 * 4,
  });

  grpcServer.addService(inventoryProto.InventoryService.service, {
    checkAndReserve,
    release,
  });

  const GRPC_PORT = process.env.GRPC_PORT || 50051;
  const HEALTH_PORT = process.env.HEALTH_PORT || 8080;

  grpcServer.bindAsync(
    `0.0.0.0:${GRPC_PORT}`,
    grpc.ServerCredentials.createInsecure(), // Use TLS certs in production
    (err, port) => {
      if (err) {
        logger.error({ err }, 'Failed to bind gRPC server');
        process.exit(1);
      }
      grpcServer.start();
      logger.info({ port }, 'Inventory gRPC server started');
    }
  );

  const healthServer = startHealthServer(HEALTH_PORT);

  const shutdown = async (signal) => {
    logger.info({ signal }, 'Received shutdown signal');
    grpcServer.tryShutdown(async () => {
      healthServer.close();
      await disconnect();
      logger.info('Inventory Service shut down cleanly');
      process.exit(0);
    });

    setTimeout(() => {
      logger.error('Forced shutdown after timeout');
      process.exit(1);
    }, 10_000);
  };

  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));
};

start().catch((err) => {
  logger.error({ err }, 'Fatal: failed to start Inventory Service');
  process.exit(1);
});

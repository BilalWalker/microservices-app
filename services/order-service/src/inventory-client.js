'use strict';

/**
 * gRPC client for Inventory Service.
 *
 * Why gRPC here instead of REST?
 *  - Strongly typed contract: the .proto file is the source of truth.
 *    Mismatched field names or types are caught at startup, not at runtime.
 *  - Efficient binary serialization (Protocol Buffers) vs JSON.
 *  - Built-in deadline/timeout support.
 *  - This is a synchronous call — we NEED the answer before continuing.
 *    (Kafka would be wrong here because we can't wait for a Kafka reply in a request/response loop.)
 */

const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const path = require('path');
const pino = require('pino');

const logger = pino({ level: 'info' });

// Load the proto definition — shared with inventory-service
const PROTO_PATH = path.join(__dirname, '../proto/inventory.proto');

const packageDefinition = protoLoader.loadSync(PROTO_PATH, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});

const { inventory: inventoryProto } = grpc.loadPackageDefinition(packageDefinition);

// Lazily initialized — the gRPC channel is created once and reused
let _client;

const getClient = () => {
  if (!_client) {
    const url = process.env.INVENTORY_GRPC_URL || 'localhost:50051';
    _client = new inventoryProto.InventoryService(
      url,
      grpc.credentials.createInsecure(), // TLS in production
      {
        'grpc.keepalive_time_ms': 10_000,
        'grpc.keepalive_timeout_ms': 5_000,
      }
    );
    logger.info({ url }, 'gRPC inventory client initialised');
  }
  return _client;
};

/**
 * Calls CheckAndReserve on the Inventory Service.
 * Returns { success, message, remaining_stock }
 */
const checkAndReserve = ({ productId, quantity, orderId }) => {
  return new Promise((resolve, reject) => {
    const deadline = new Date(Date.now() + 5_000); // 5s deadline

    getClient().CheckAndReserve(
      { product_id: productId, quantity, order_id: orderId },
      { deadline },
      (err, response) => {
        if (err) {
          logger.error({ err, productId, orderId }, 'gRPC CheckAndReserve failed');
          return reject(err);
        }
        logger.info({ productId, orderId, response }, 'gRPC CheckAndReserve response');
        resolve(response);
      }
    );
  });
};

/**
 * Releases previously reserved stock (e.g. on order cancellation).
 */
const release = ({ productId, quantity, orderId }) => {
  return new Promise((resolve, reject) => {
    const deadline = new Date(Date.now() + 5_000);

    getClient().Release(
      { product_id: productId, quantity, order_id: orderId },
      { deadline },
      (err, response) => {
        if (err) return reject(err);
        resolve(response);
      }
    );
  });
};

module.exports = { checkAndReserve, release };

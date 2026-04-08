'use strict';

/**
 * Order Service owns this Postgres database entirely.
 * No other service connects here — this is the "database per service" pattern.
 * If Inventory Service needs order data it must call Order Service's API.
 */

const { Pool } = require('pg');
const pino = require('pino');

const logger = pino({ level: 'info' });

// Pool manages a set of reusable connections — never create a new client per query
const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  max: 10,              // maximum pool size
  idleTimeoutMillis: 30_000,
  connectionTimeoutMillis: 5_000,
});

pool.on('error', (err) => {
  logger.error({ err }, 'Unexpected Postgres pool error');
});

/**
 * Creates the orders table if it doesn't exist.
 * In production this would be managed by a migration tool (Flyway, node-pg-migrate, etc.)
 */
const initDB = async () => {
  const client = await pool.connect();
  try {
    await client.query(`
      CREATE TABLE IF NOT EXISTS orders (
        id             UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
        customer_id    VARCHAR(255) NOT NULL,
        product_id     VARCHAR(255) NOT NULL,
        quantity       INTEGER      NOT NULL CHECK (quantity > 0),
        status         VARCHAR(50)  NOT NULL DEFAULT 'pending'
                                    CHECK (status IN ('pending', 'confirmed', 'failed')),
        total_amount   NUMERIC(10,2),
        failure_reason TEXT,
        created_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
        updated_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW()
      );

      -- Index for customer lookups
      CREATE INDEX IF NOT EXISTS idx_orders_customer_id ON orders (customer_id);
    `);
    logger.info('Database schema initialized');
  } finally {
    client.release();
  }
};

const createOrder = async ({ customerId, productId, quantity, status, totalAmount, failureReason }) => {
  const { rows } = await pool.query(
    `INSERT INTO orders (customer_id, product_id, quantity, status, total_amount, failure_reason)
     VALUES ($1, $2, $3, $4, $5, $6)
     RETURNING *`,
    [customerId, productId, quantity, status, totalAmount ?? null, failureReason ?? null]
  );
  return rows[0];
};

const getOrderById = async (id) => {
  const { rows } = await pool.query(
    'SELECT * FROM orders WHERE id = $1',
    [id]
  );
  return rows[0] ?? null;
};

const closePool = async () => {
  await pool.end();
  logger.info('Postgres pool closed');
};

module.exports = { initDB, createOrder, getOrderById, closePool };

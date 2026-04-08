'use strict';

/**
 * Inventory Service owns this Redis instance entirely.
 * Stock is stored as: stock:{productId} → integer quantity
 *
 * Why Redis?
 *  - Stock reservation is a high-contention operation. Under load, many orders
 *    attempt to reserve the same product simultaneously.
 *  - Redis is single-threaded, so all operations are inherently atomic.
 *  - Lua scripts execute atomically on the Redis server — no race conditions
 *    between the READ and the DECREMENT.
 */

const Redis = require('ioredis');
const pino = require('pino');

const logger = pino({ level: 'info' });

let _redis;

const getRedis = () => {
  if (!_redis) {
    _redis = new Redis(process.env.REDIS_URL || 'redis://localhost:6379', {
      maxRetriesPerRequest: 3,
      enableReadyCheck: true,
    });
    _redis.on('connect', () => logger.info('Redis connected'));
    _redis.on('error', (err) => logger.error({ err }, 'Redis error'));
  }
  return _redis;
};

// Seed initial stock for known products on startup (idempotent — SETNX won't overwrite)
const SEED_PRODUCTS = {
  laptop: 100,
  phone:  200,
  tablet:  50,
};

const seedStock = async () => {
  const redis = getRedis();
  for (const [productId, qty] of Object.entries(SEED_PRODUCTS)) {
    // SETNX = SET if Not eXists — safe to call on every startup
    const set = await redis.setnx(`stock:${productId}`, qty);
    if (set === 1) {
      logger.info({ productId, qty }, 'Product stock seeded');
    } else {
      const current = await redis.get(`stock:${productId}`);
      logger.info({ productId, current }, 'Product stock already exists, skipping seed');
    }
  }
};

/**
 * Atomically checks and decrements stock using a Lua script.
 *
 * Lua scripts run atomically on Redis — the check and decrement happen as
 * a single operation with no other commands interleaved. This prevents
 * the classic TOCTOU (time-of-check/time-of-use) race condition.
 *
 * Return codes:
 *   -1 = product key not found
 *   -2 = insufficient stock
 *   N  = remaining stock after reservation (success)
 */
const RESERVE_SCRIPT = `
  local key     = KEYS[1]
  local want    = tonumber(ARGV[1])
  local current = tonumber(redis.call('GET', key))

  if current == nil then
    return -1
  end

  if current < want then
    return -2
  end

  redis.call('DECRBY', key, want)
  return redis.call('GET', key)
`;

const reserveStock = async (productId, quantity) => {
  const redis = getRedis();
  const result = await redis.eval(RESERVE_SCRIPT, 1, `stock:${productId}`, quantity);

  if (result === -1) {
    return { success: false, message: `Product '${productId}' not found`, remainingStock: 0 };
  }
  if (result === -2) {
    const current = await redis.get(`stock:${productId}`);
    return {
      success: false,
      message: `Insufficient stock — requested ${quantity}, available ${current}`,
      remainingStock: parseInt(current, 10),
    };
  }

  return { success: true, message: 'Stock reserved', remainingStock: parseInt(result, 10) };
};

/**
 * Returns previously reserved stock (e.g. on cancellation or rollback).
 */
const releaseStock = async (productId, quantity) => {
  const redis = getRedis();
  const newStock = await redis.incrby(`stock:${productId}`, quantity);
  return { success: true, message: 'Stock released', remainingStock: newStock };
};

const disconnect = async () => {
  if (_redis) {
    await _redis.quit();
    logger.info('Redis disconnected');
  }
};

module.exports = { getRedis, seedStock, reserveStock, releaseStock, disconnect };

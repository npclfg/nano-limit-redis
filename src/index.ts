import type { Redis } from "ioredis";

/**
 * Result of a rate limit check.
 */
export interface RateLimitResult {
  /** Whether the request is allowed. */
  allowed: boolean;
  /** Remaining requests in the current window. */
  remaining: number;
  /** Unix timestamp (ms) when the limit resets. */
  resetAt: number;
  /** Current request count in the window. */
  current: number;
  /** The configured limit. */
  limit: number;
}

/**
 * Options for creating a rate limiter.
 */
export interface RateLimitOptions {
  /** Maximum requests per interval. */
  limit: number;
  /** Interval in milliseconds. Default: 60000 (1 minute). Must be a positive integer. */
  interval?: number;
  /** Prefix for Redis keys. Default: "ratelimit" */
  prefix?: string;
}

/**
 * A rate limiter function.
 */
export interface RateLimiter {
  /**
   * Check and consume one request from the rate limit.
   * @param key - The rate limit key (e.g., user ID, IP address).
   * @returns The rate limit result.
   */
  (key: string): Promise<RateLimitResult>;

  /**
   * Check the current rate limit status without consuming.
   * @param key - The rate limit key.
   * @returns The rate limit result.
   */
  peek(key: string): Promise<RateLimitResult>;

  /**
   * Reset the rate limit for a key.
   * @param key - The rate limit key.
   */
  reset(key: string): Promise<void>;
}

// Maximum key length to prevent abuse
const MAX_KEY_LENGTH = 200;

// Maximum interval (1 year in ms)
const MAX_INTERVAL = 86400000 * 365;

// Valid key pattern (alphanumeric, underscore, hyphen, dot, colon)
const VALID_KEY_PATTERN = /^[a-zA-Z0-9_.\-:]+$/;

/**
 * Sliding window counter Lua script.
 *
 * Uses two fixed windows and interpolates for a sliding window effect.
 * This gives accuracy close to a true sliding window with O(1) memory per key.
 *
 * Keys: [currentWindowKey, previousWindowKey]
 * Args: [limit, windowMs, now, consume (0 or 1)]
 *
 * Returns: [allowed (0/1), remaining, resetAt, current, limit]
 */
const SLIDING_WINDOW_SCRIPT = `
local currentKey = KEYS[1]
local previousKey = KEYS[2]
local limit = tonumber(ARGV[1])
local windowMs = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local consume = tonumber(ARGV[4])

-- Calculate window boundaries
local currentWindow = math.floor(now / windowMs)
local currentWindowStart = currentWindow * windowMs
local windowProgress = (now - currentWindowStart) / windowMs

-- Get counts from both windows
local currentCount = tonumber(redis.call('GET', currentKey) or '0')
local previousCount = tonumber(redis.call('GET', previousKey) or '0')

-- Calculate weighted count using sliding window
-- Weight the previous window by (1 - progress) since it's "sliding out"
local weightedCount = math.floor(previousCount * (1 - windowProgress) + currentCount)

-- Check if allowed
local remaining = math.max(0, limit - weightedCount)
local allowed = remaining > 0 and 1 or 0
local finalCount = weightedCount

-- If consuming and allowed, increment current window
if consume == 1 and allowed == 1 then
  redis.call('INCR', currentKey)
  -- Set TTL to 2 windows to ensure cleanup
  redis.call('PEXPIRE', currentKey, windowMs * 2)
  remaining = remaining - 1
  finalCount = weightedCount + 1
end

-- Calculate reset time (end of current window)
local resetAt = currentWindowStart + windowMs

return {allowed, remaining, resetAt, finalCount, limit}
`;

/**
 * Peek script - same as sliding window but never consumes.
 */
const PEEK_SCRIPT = `
local currentKey = KEYS[1]
local previousKey = KEYS[2]
local limit = tonumber(ARGV[1])
local windowMs = tonumber(ARGV[2])
local now = tonumber(ARGV[3])

-- Calculate window boundaries
local currentWindow = math.floor(now / windowMs)
local currentWindowStart = currentWindow * windowMs
local windowProgress = (now - currentWindowStart) / windowMs

-- Get counts from both windows
local currentCount = tonumber(redis.call('GET', currentKey) or '0')
local previousCount = tonumber(redis.call('GET', previousKey) or '0')

-- Calculate weighted count
local weightedCount = math.floor(previousCount * (1 - windowProgress) + currentCount)
local remaining = math.max(0, limit - weightedCount)
local allowed = remaining > 0 and 1 or 0
local resetAt = currentWindowStart + windowMs

return {allowed, remaining, resetAt, weightedCount, limit}
`;

/**
 * Script SHA cache per Redis instance.
 */
interface ScriptCache {
  slidingWindow: string;
  peek: string;
}

const scriptCache = new WeakMap<Redis, ScriptCache>();
const loadingPromises = new WeakMap<Redis, Promise<ScriptCache>>();

/**
 * Load and cache the Lua scripts for a Redis instance.
 */
async function ensureScriptsLoaded(redis: Redis): Promise<ScriptCache> {
  // Check cache first
  const cached = scriptCache.get(redis);
  if (cached) {
    return cached;
  }

  // Check if already loading
  let loading = loadingPromises.get(redis);
  if (loading) {
    return loading;
  }

  // Start loading
  loading = (async () => {
    const [sha1, sha2] = await Promise.all([
      redis.script("LOAD", SLIDING_WINDOW_SCRIPT) as Promise<string>,
      redis.script("LOAD", PEEK_SCRIPT) as Promise<string>,
    ]);

    const result: ScriptCache = { slidingWindow: sha1, peek: sha2 };
    scriptCache.set(redis, result);
    loadingPromises.delete(redis);
    return result;
  })();

  loadingPromises.set(redis, loading);
  return loading;
}

/**
 * Execute a Lua script with fallback to EVAL if script not loaded.
 */
async function execScript(
  redis: Redis,
  sha: string,
  script: string,
  keys: string[],
  args: (string | number)[]
): Promise<[number, number, number, number, number]> {
  try {
    const result = await redis.evalsha(sha, keys.length, ...keys, ...args);
    return result as [number, number, number, number, number];
  } catch (error: unknown) {
    // Script not loaded, fallback to EVAL and clear cache
    if (error instanceof Error && error.message.includes("NOSCRIPT")) {
      scriptCache.delete(redis);
      loadingPromises.delete(redis);
      const result = await redis.eval(script, keys.length, ...keys, ...args);
      return result as [number, number, number, number, number];
    }
    throw error;
  }
}

/**
 * Validate a rate limit key.
 */
function validateKey(key: string): void {
  if (typeof key !== "string" || key.length === 0) {
    throw new TypeError("key must be a non-empty string");
  }
  if (key.length > MAX_KEY_LENGTH) {
    throw new TypeError(`key must not exceed ${MAX_KEY_LENGTH} characters`);
  }
  if (!VALID_KEY_PATTERN.test(key)) {
    throw new TypeError("key contains invalid characters (allowed: a-z, A-Z, 0-9, _, -, ., :)");
  }
}

/**
 * Create a distributed rate limiter using Redis.
 *
 * Uses a sliding window counter algorithm for accurate rate limiting
 * with O(1) memory per key. All operations are atomic via Lua scripts.
 *
 * @param redis - ioredis client instance.
 * @param options - Rate limit configuration.
 * @returns A rate limiter function.
 *
 * @example
 * ```typescript
 * import Redis from "ioredis";
 * import { createRedisLimit } from "@npclfg/nano-limit-redis";
 *
 * const redis = new Redis();
 * const limit = createRedisLimit(redis, {
 *   limit: 100,      // 100 requests
 *   interval: 60000, // per minute
 * });
 *
 * // Check rate limit for a user
 * const result = await limit("user:123");
 * if (!result.allowed) {
 *   console.log(`Rate limited. Retry after ${result.resetAt - Date.now()}ms`);
 * }
 * ```
 */
export function createRedisLimit(redis: Redis, options: RateLimitOptions): RateLimiter {
  const { limit, interval = 60000, prefix = "ratelimit" } = options;

  // Validate redis instance
  if (!redis || typeof redis.evalsha !== "function") {
    throw new TypeError("redis must be a valid ioredis instance");
  }

  // Validate options
  if (!Number.isInteger(limit) || limit <= 0) {
    throw new TypeError("limit must be a positive integer");
  }
  if (!Number.isInteger(interval) || interval <= 0 || interval > MAX_INTERVAL) {
    throw new TypeError(`interval must be a positive integer not exceeding ${MAX_INTERVAL}`);
  }

  async function checkLimit(key: string, consume: boolean): Promise<RateLimitResult> {
    const now = Date.now();
    const currentWindow = Math.floor(now / interval);

    const currentKey = `${prefix}:${key}:${currentWindow}`;
    const previousKey = `${prefix}:${key}:${currentWindow - 1}`;

    const shas = await ensureScriptsLoaded(redis);

    const [allowed, remaining, resetAt, current, limitVal] = await execScript(
      redis,
      consume ? shas.slidingWindow : shas.peek,
      consume ? SLIDING_WINDOW_SCRIPT : PEEK_SCRIPT,
      [currentKey, previousKey],
      [limit, interval, now, consume ? 1 : 0]
    );

    return {
      allowed: allowed === 1,
      remaining,
      resetAt,
      current,
      limit: limitVal,
    };
  }

  const rateLimiter = (key: string): Promise<RateLimitResult> => {
    validateKey(key);
    return checkLimit(key, true);
  };

  rateLimiter.peek = (key: string): Promise<RateLimitResult> => {
    validateKey(key);
    return checkLimit(key, false);
  };

  rateLimiter.reset = async (key: string): Promise<void> => {
    validateKey(key);
    const now = Date.now();
    const currentWindow = Math.floor(now / interval);
    const currentKey = `${prefix}:${key}:${currentWindow}`;
    const previousKey = `${prefix}:${key}:${currentWindow - 1}`;
    await redis.del(currentKey, previousKey);
  };

  return rateLimiter;
}

/**
 * Create a rate limiter with a fixed prefix.
 *
 * Convenience wrapper that prepends a prefix to all keys.
 *
 * @param redis - ioredis client instance.
 * @param prefix - Prefix for all keys (e.g., "api", "user").
 * @param options - Rate limit configuration.
 * @returns A rate limiter function.
 *
 * @example
 * ```typescript
 * const apiLimit = createPrefixedLimit(redis, "api", { limit: 1000, interval: 60000 });
 * const userLimit = createPrefixedLimit(redis, "user", { limit: 100, interval: 60000 });
 *
 * await apiLimit("endpoint:/users");
 * await userLimit("123");
 * ```
 */
export function createPrefixedLimit(
  redis: Redis,
  keyPrefix: string,
  options: RateLimitOptions
): RateLimiter {
  const limiter = createRedisLimit(redis, options);

  const prefixedLimiter = (key: string): Promise<RateLimitResult> => {
    return limiter(`${keyPrefix}:${key}`);
  };

  prefixedLimiter.peek = (key: string): Promise<RateLimitResult> => {
    return limiter.peek(`${keyPrefix}:${key}`);
  };

  prefixedLimiter.reset = (key: string): Promise<void> => {
    return limiter.reset(`${keyPrefix}:${key}`);
  };

  return prefixedLimiter;
}

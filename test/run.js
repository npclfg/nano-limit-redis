const Redis = require("ioredis");
const { createRedisLimit, createPrefixedLimit } = require("../dist/cjs/index.js");

let passed = 0;
let failed = 0;
let redis;

async function test(name, fn) {
  try {
    await fn();
    console.log(`  ✓ ${name}`);
    passed++;
  } catch (error) {
    console.log(`  ✗ ${name}`);
    console.log(`    ${error.message}`);
    failed++;
  }
}

function assert(condition, message = "Assertion failed") {
  if (!condition) throw new Error(message);
}

function assertEqual(actual, expected, message) {
  if (actual !== expected) {
    throw new Error(
      message || `Expected ${JSON.stringify(expected)}, got ${JSON.stringify(actual)}`
    );
  }
}

async function cleanup(pattern) {
  const keys = await redis.keys(pattern);
  if (keys.length > 0) {
    await redis.del(...keys);
  }
}

async function run() {
  console.log("\nConnecting to Redis...");

  try {
    redis = new Redis({
      host: process.env.REDIS_HOST || "localhost",
      port: process.env.REDIS_PORT || 6379,
      maxRetriesPerRequest: 1,
      retryStrategy: () => null,
    });

    // Test connection
    await redis.ping();
    console.log("Connected to Redis\n");
  } catch (error) {
    console.log("Could not connect to Redis. Skipping integration tests.");
    console.log("Start Redis with: docker run -p 6379:6379 redis:alpine\n");
    process.exit(0);
  }

  try {
    console.log("Basic Rate Limiting");

    await test("should allow requests within limit", async () => {
      await cleanup("ratelimit:test-basic:*");
      const limit = createRedisLimit(redis, { limit: 5, interval: 10000 });

      const r1 = await limit("test-basic");
      assert(r1.allowed, "First request should be allowed");
      assertEqual(r1.remaining, 4);
      assertEqual(r1.limit, 5);

      const r2 = await limit("test-basic");
      assert(r2.allowed, "Second request should be allowed");
      assertEqual(r2.remaining, 3);
    });

    await test("should block requests over limit", async () => {
      await cleanup("ratelimit:test-block:*");
      const limit = createRedisLimit(redis, { limit: 3, interval: 10000 });

      await limit("test-block");
      await limit("test-block");
      await limit("test-block");

      const r4 = await limit("test-block");
      assert(!r4.allowed, "Fourth request should be blocked");
      assertEqual(r4.remaining, 0);
    });

    await test("should return correct resetAt timestamp", async () => {
      await cleanup("ratelimit:test-reset:*");
      const interval = 10000;
      const limit = createRedisLimit(redis, { limit: 5, interval });

      const now = Date.now();
      const result = await limit("test-reset");

      const expectedResetWindow = Math.floor(now / interval) * interval + interval;
      // Allow 1 second tolerance for timing
      assert(
        Math.abs(result.resetAt - expectedResetWindow) < 1000,
        `resetAt should be near end of window: expected ~${expectedResetWindow}, got ${result.resetAt}`
      );
    });

    await test("should isolate different keys", async () => {
      await cleanup("ratelimit:test-iso-*");
      const limit = createRedisLimit(redis, { limit: 2, interval: 10000 });

      await limit("test-iso-a");
      await limit("test-iso-a");

      const ra = await limit("test-iso-a");
      assert(!ra.allowed, "Key A should be blocked");

      const rb = await limit("test-iso-b");
      assert(rb.allowed, "Key B should be allowed");
      assertEqual(rb.remaining, 1);
    });

    console.log("\nPeek (Non-Consuming Check)");

    await test("should not consume on peek", async () => {
      await cleanup("ratelimit:test-peek:*");
      const limit = createRedisLimit(redis, { limit: 3, interval: 10000 });

      const p1 = await limit.peek("test-peek");
      assertEqual(p1.remaining, 3, "Peek should show full remaining");

      const p2 = await limit.peek("test-peek");
      assertEqual(p2.remaining, 3, "Peek should not consume");

      await limit("test-peek"); // Consume one

      const p3 = await limit.peek("test-peek");
      assertEqual(p3.remaining, 2, "Peek should reflect consumed");
    });

    console.log("\nReset");

    await test("should reset rate limit", async () => {
      await cleanup("ratelimit:test-reset-fn:*");
      const limit = createRedisLimit(redis, { limit: 2, interval: 10000 });

      await limit("test-reset-fn");
      await limit("test-reset-fn");

      const blocked = await limit("test-reset-fn");
      assert(!blocked.allowed, "Should be blocked");

      await limit.reset("test-reset-fn");

      const afterReset = await limit("test-reset-fn");
      assert(afterReset.allowed, "Should be allowed after reset");
      assertEqual(afterReset.remaining, 1);
    });

    console.log("\nPrefixed Limiter");

    await test("should prefix keys correctly", async () => {
      await cleanup("ratelimit:api:*");
      const apiLimit = createPrefixedLimit(redis, "api", { limit: 5, interval: 10000 });

      const result = await apiLimit("endpoint");
      assert(result.allowed);
      assertEqual(result.remaining, 4);

      // Verify the key was created with prefix
      const keys = await redis.keys("ratelimit:api:endpoint:*");
      assert(keys.length > 0, "Should have created prefixed key");
    });

    console.log("\nInput Validation");

    await test("should reject invalid limit", () => {
      let threw = false;
      try {
        createRedisLimit(redis, { limit: 0, interval: 1000 });
      } catch (error) {
        threw = true;
        assert(error instanceof TypeError);
      }
      assert(threw, "Should throw for invalid limit");
    });

    await test("should reject invalid interval", () => {
      let threw = false;
      try {
        createRedisLimit(redis, { limit: 10, interval: -1 });
      } catch (error) {
        threw = true;
        assert(error instanceof TypeError);
      }
      assert(threw, "Should throw for invalid interval");
    });

    await test("should reject empty key", async () => {
      const limit = createRedisLimit(redis, { limit: 10, interval: 1000 });
      let threw = false;
      try {
        await limit("");
      } catch (error) {
        threw = true;
        assert(error instanceof TypeError);
      }
      assert(threw, "Should throw for empty key");
    });

    console.log("\nSliding Window Behavior");

    await test("should weight previous window correctly", async () => {
      await cleanup("ratelimit:test-sliding:*");
      const interval = 1000;
      const limit = createRedisLimit(redis, { limit: 10, interval });

      // Fill up the current window
      for (let i = 0; i < 10; i++) {
        await limit("test-sliding");
      }

      const blocked = await limit("test-sliding");
      assert(!blocked.allowed, "Should be blocked at limit");

      // Wait for a full window to pass, plus half of the next window
      // This ensures requests are in previous window and we're ~50% through current
      await new Promise((resolve) => setTimeout(resolve, interval + interval / 2));

      // After 1.5 intervals, previous window has 10 requests with ~50% weight
      const afterSlide = await limit.peek("test-sliding");
      // Weighted count ~= 10 * 0.5 = 5, so remaining ~= 5
      assert(afterSlide.remaining >= 3, `Should have some capacity back, got remaining=${afterSlide.remaining}`);
    });

    console.log("\nConcurrent Requests");

    await test("should handle concurrent requests atomically", async () => {
      await cleanup("ratelimit:test-concurrent:*");
      const limit = createRedisLimit(redis, { limit: 10, interval: 10000 });

      // Send 15 concurrent requests
      const promises = Array.from({ length: 15 }, () => limit("test-concurrent"));
      const results = await Promise.all(promises);

      const allowed = results.filter((r) => r.allowed).length;
      const blocked = results.filter((r) => !r.allowed).length;

      assertEqual(allowed, 10, "Exactly 10 should be allowed");
      assertEqual(blocked, 5, "Exactly 5 should be blocked");
    });

    console.log("\n---");
    console.log(`${passed} passing, ${failed} failing`);
  } finally {
    // Cleanup test keys
    await cleanup("ratelimit:test-*");
    await redis.quit();
  }

  process.exit(failed > 0 ? 1 : 0);
}

run().catch((error) => {
  console.error(error);
  if (redis) redis.quit();
  process.exit(1);
});

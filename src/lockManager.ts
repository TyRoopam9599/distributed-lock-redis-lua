/**
 * lockManager.ts
 *
 * Distributed Table-Booking Lock via Redis + Lua
 * ─────────────────────────────────────────────────────────────────────────────
 *
 * WHY A DISTRIBUTED LOCK?
 * ────────────────────────
 * A database `SELECT … FOR UPDATE` is fine when you have a single DB node.
 * The moment you scale to multiple Node.js replicas (or serverless functions),
 * two processes can race through the read phase before either one writes,
 * producing a classic "double-booking" race condition.
 *
 * Redis solves this because all commands against a single key are serialised
 * by the Redis event loop — it is *physically* single-threaded for command
 * execution. The lock lives in Redis; every app replica talks to the same
 * instance, so the guarantee is cluster-wide.
 *
 * WHY LUA?
 * ─────────
 * A Lua script executed via EVAL runs atomically inside Redis — no other
 * client command can interleave with it.  Without Lua you'd need two round-
 * trips (GET … SET NX), and another process could sneak in between them.
 *
 * ARCHITECTURE AT A GLANCE
 * ─────────────────────────
 *   Acquire lock  →  Run booking transaction  →  Release lock
 *        ↑                                             ↑
 *   Lua atomic SET NX PX                       Lua atomic DEL (owner-checked)
 *
 *   If process crashes between acquire and release → TTL auto-expires the key.
 */

import Redis from "ioredis";
import { randomUUID } from "crypto";
import * as dotenv from "dotenv";

dotenv.config();

// ─── Redis Connection ─────────────────────────────────────────────────────────

/**
 * A single shared Redis client.  In production you might inject this via a
 * dependency-injection container, but for this sample a module-level singleton
 * is clear and sufficient.
 *
 * Note: ioredis automatically handles reconnections with exponential
 * back-off.  You do NOT need to wrap every call in a try/catch for transient
 * network blips — ioredis queues commands during reconnection by default.
 */
const redis = new Redis(process.env.REDIS_URL ?? "redis://localhost:6379", {
  // Name shows up in Redis CLIENT LIST output — invaluable during debugging.
  connectionName: "table-lock-manager",

  // Note: enableOfflineQueue defaults to true, which buffers commands
  // until the TCP connection is established.  Setting it to false is only
  // appropriate when you want to fail fast on *sustained* unavailability
  // (e.g., a health-check probe), NOT at startup when the first command
  // may fire before the async handshake completes.

  // Retry strategy: cap at 3 retries so integration tests don't stall.
  maxRetriesPerRequest: 3,
});

redis.on("error", (err) => {
  // Emit but don't crash — ioredis will attempt to reconnect.
  console.error("[Redis] Connection error:", err.message);
});

// ─── Constants ────────────────────────────────────────────────────────────────

/**
 * The prefix used for every lock key stored in Redis.
 * Namespacing prevents accidental collisions with other features that
 * also use Redis (caching, sessions, rate-limiting, etc.).
 */
const LOCK_KEY_PREFIX = "lock:table:";

/**
 * Default TTL in milliseconds.  The env variable lets ops teams tune this
 * without a code deploy — important in production environments.
 */
const DEFAULT_TTL_MS = parseInt(process.env.LOCK_TTL_MS ?? "5000", 10);

// ─── Lua Scripts ─────────────────────────────────────────────────────────────

/**
 * ACQUIRE LOCK — Lua Script
 * ───────────────────────────────────────────────────────────────────────────
 * Atomically: if the key does NOT exist, create it with the caller's unique
 * token and a TTL; otherwise do nothing.
 *
 * KEYS[1] → the Redis key  (e.g. "lock:table:42")
 * ARGV[1] → the owner token (UUID unique per booking attempt)
 * ARGV[2] → TTL in milliseconds
 *
 * Returns: "OK" on success, nil on failure (key already exists).
 *
 * Note: SET NX PX is actually a single atomic command in Redis ≥ 2.6.12
 * and could replace this Lua script for the *acquire* path.  We use Lua here
 * to make the pattern explicit and extensible (e.g., you can add retry-count
 * logic or owner metadata inside the same script without extra round-trips).
 */
const ACQUIRE_LOCK_SCRIPT = `
  local key   = KEYS[1]
  local token = ARGV[1]
  local ttl   = tonumber(ARGV[2])

  -- SET key token NX PX ttl
  -- NX  → only set if Not eXists
  -- PX  → expiry in milliseconds  (never omit this — it's your safety net)
  return redis.call('SET', key, token, 'NX', 'PX', ttl)
`;

/**
 * RELEASE LOCK — Lua Script
 * ───────────────────────────────────────────────────────────────────────────
 * Atomically: only DELETE the key if its value matches the caller's token.
 *
 * This is the critical safety check.  Without it, Process A could delete
 * a lock that was legitimately acquired by Process B after A's TTL expired.
 *
 * Timeline of the bug this script prevents:
 *   t=0   Process A acquires lock, token="uuid-A"
 *   t=5s  A's TTL expires (A was slow)
 *   t=5s  Process B acquires lock, token="uuid-B"
 *   t=5s  Process A finally finishes, naively calls DEL → deletes B's lock!
 *   t=5s  Process C sneaks in and double-books the table.
 *
 * By checking the token before deleting, A's DEL is a no-op (returns 0)
 * because the stored value is now "uuid-B", not "uuid-A".
 *
 * Returns: 1 if the lock was released, 0 if we didn't own it (or it expired).
 */
const RELEASE_LOCK_SCRIPT = `
  local key   = KEYS[1]
  local token = ARGV[1]

  if redis.call('GET', key) == token then
    return redis.call('DEL', key)
  else
    -- We no longer own this lock (expired or stolen).  Return 0, not an error,
    -- so the caller can log a warning without crashing the process.
    return 0
  end
`;

// ─── Types ────────────────────────────────────────────────────────────────────

interface LockHandle {
  /** The unique token identifying this lock acquisition. */
  token: string;
  /** Releases the lock.  Returns true if we successfully released it. */
  release: () => Promise<boolean>;
}

interface BookingResult {
  success: boolean;
  message: string;
}

// ─── Core Lock Functions ──────────────────────────────────────────────────────

/**
 * Attempts to acquire a distributed lock on a restaurant table.
 *
 * @param tableId   - The table identifier (e.g. "42").
 * @param ttlMs     - How long the lock lives before Redis auto-expires it.
 * @returns         - A LockHandle (with a release() method) on success,
 *                    or null if the lock is already held.
 *
 * Note: Returning null instead of throwing keeps the call-site clean.
 * The caller decides whether to retry, queue the request, or reject it.
 * Throwing would force try/catch everywhere and muddy the control flow.
 */
async function acquireLock(
  tableId: string,
  ttlMs: number = DEFAULT_TTL_MS
): Promise<LockHandle | null> {
  const key = `${LOCK_KEY_PREFIX}${tableId}`;

  // A UUID is the simplest correct choice for an owner token:
  //   - Cryptographically random (negligible collision probability)
  //   - Built into Node's crypto module (no extra dependency)
  //   - Human-readable in Redis CLI for debugging
  const token = randomUUID();

  // EVAL takes: script, numkeys, [keys...], [args...]
  const result = await redis.eval(
    ACQUIRE_LOCK_SCRIPT,
    1,      // number of KEYS arguments
    key,    // KEYS[1]
    token,  // ARGV[1]
    ttlMs   // ARGV[2]
  );

  if (result !== "OK") {
    // Another process holds the lock.  The caller should handle this gracefully.
    return null;
  }

  console.log(
    `  [Lock] ACQUIRED — key="${key}"  token="${token}"  ttl=${ttlMs}ms`
  );

  return {
    token,
    release: async (): Promise<boolean> => {
      const released = await redis.eval(
        RELEASE_LOCK_SCRIPT,
        1,
        key,
        token
      );

      if (released === 1) {
        console.log(`  [Lock] RELEASED — key="${key}"  token="${token}"`);
        return true;
      } else {
        // The lock expired before we could release it.  This is a warning, not
        // a crash: the table is already unlocked by Redis TTL.  Log it so the
        // ops team can tune LOCK_TTL_MS if it happens frequently.
        console.warn(
          `  [Lock] WARN — Lock expired before manual release.` +
            `  key="${key}"  token="${token}"`
        );
        return false;
      }
    },
  };
}

// ─── Booking Business Logic ───────────────────────────────────────────────────

/**
 * Simulates a booking transaction once we hold the lock.
 *
 * In a real system this is where you'd:
 *   1. Open a DB transaction
 *   2. Re-verify the table is still free (double-check inside the lock)
 *   3. Write the booking row
 *   4. Commit
 *   5. Send confirmation email / push notification
 *
 * We sleep here to make the race condition visible in the logs.
 */
async function performBookingTransaction(
  tableId: string,
  guestName: string,
  processingDelayMs: number
): Promise<void> {
  console.log(
    `  [DB]   Writing booking: table=${tableId}  guest="${guestName}"`
  );
  await sleep(processingDelayMs);
  console.log(`  [DB]   Committed: table=${tableId}  guest="${guestName}"`);
}

/**
 * The public API: attempt to book a table.
 *
 * @param tableId           - Which table to book.
 * @param guestName         - Name for the reservation.
 * @param processingDelayMs - Artificial delay simulating DB work.
 */
async function bookTable(
  tableId: string,
  guestName: string,
  processingDelayMs = 200
): Promise<BookingResult> {
  const lock = await acquireLock(tableId);

  if (!lock) {
    // Lock contention: another process is booking this table right now.
    // Return a structured failure — the API layer can translate this to
    // HTTP 409 Conflict or enqueue a retry.
    return {
      success: false,
      message: `Table ${tableId} is currently being booked by another request. Please try again.`,
    };
  }

  try {
    await performBookingTransaction(tableId, guestName, processingDelayMs);
    return {
      success: true,
      message: `Table ${tableId} successfully booked for "${guestName}".`,
    };
  } finally {
    // ALWAYS release in a finally block.  If performBookingTransaction throws,
    // we still release the lock so the table doesn't stay blocked until TTL.
    // The TTL is the last line of defence; manual release is the first.
    await lock.release();
  }
}

// ─── Failure Simulation ───────────────────────────────────────────────────────

/**
 * SCENARIO 1: Normal sequential bookings (baseline — should both succeed).
 */
async function runSequentialDemo(): Promise<void> {
  console.log("\n═══════════════════════════════════════════════════════════");
  console.log(" SCENARIO 1: Sequential Bookings (baseline — no conflict)");
  console.log("═══════════════════════════════════════════════════════════");

  const r1 = await bookTable("T1", "Alice");
  console.log("\n Result:", r1.message);

  const r2 = await bookTable("T1", "Bob");
  console.log(" Result:", r2.message);
}

/**
 * SCENARIO 2: Concurrent race condition.
 *
 * Two async "processes" try to book the SAME table at the EXACT same
 * millisecond (Promise.all launches them simultaneously).
 *
 * Without a distributed lock, both would read "table is free", both would
 * write, and the last write wins — a silent double-booking.
 *
 * With our Lua-backed lock, one wins atomically; the other gets a clean
 * rejection before it ever touches the database.
 */
async function runConcurrentRaceDemo(): Promise<void> {
  console.log("\n═══════════════════════════════════════════════════════════");
  console.log(" SCENARIO 2: Concurrent Race — Two Processes, Same Table");
  console.log(" Both launched at the exact same millisecond via Promise.all");
  console.log("═══════════════════════════════════════════════════════════");

  // processingDelayMs=300 ensures the first lock-holder is still mid-transaction
  // when the second attempt arrives — making the race clearly visible in logs.
  const [r1, r2] = await Promise.all([
    bookTable("T2", "Charlie", 300),
    bookTable("T2", "Diana", 300),
  ]);

  console.log("\n Result (Process 1):", r1.message);
  console.log(" Result (Process 2):", r2.message);
}

/**
 * SCENARIO 3: TTL safety net — simulates a backend crash mid-transaction.
 *
 * We acquire the lock manually, then "crash" (never release it).
 * After the TTL window, a second attempt should succeed because Redis
 * automatically expired the orphaned lock.
 */
async function runTTLExpiryDemo(): Promise<void> {
  console.log("\n═══════════════════════════════════════════════════════════");
  console.log(" SCENARIO 3: TTL Safety Net — Simulating a Backend Crash");
  console.log("═══════════════════════════════════════════════════════════");

  const SHORT_TTL = 1500; // 1.5 seconds — short so the demo runs quickly.

  console.log(
    `\n [Crash] Process A acquires lock on table T3 (TTL=${SHORT_TTL}ms)…`
  );
  const lock = await acquireLock("T3", SHORT_TTL);

  if (!lock) {
    console.error(" [Crash] Could not acquire lock — is the key stuck?");
    return;
  }

  console.log(" [Crash] Process A crashes! Lock is NEVER manually released.");
  console.log(` [Crash] Waiting ${SHORT_TTL + 500}ms for TTL to expire…`);

  // Simulate the crash by simply not calling lock.release().
  // The lock.release function exists in memory but we never invoke it.
  await sleep(SHORT_TTL + 500); // Wait a little past the TTL to be safe.

  console.log("\n [Recovery] Process B attempts to book table T3…");
  const result = await bookTable("T3", "Eve");
  console.log(" Result:", result.message);
}

// ─── Entry Point ──────────────────────────────────────────────────────────────

async function main(): Promise<void> {
  console.log("▶  Redis Distributed Lock — Restaurant Table Booking Demo");
  console.log(`   Redis URL : ${process.env.REDIS_URL ?? "redis://localhost:6379"}`);
  console.log(`   Default TTL: ${DEFAULT_TTL_MS}ms`);

  try {
    await runSequentialDemo();
    await runConcurrentRaceDemo();
    await runTTLExpiryDemo();
  } finally {
    // Always disconnect cleanly.  Without this, the process hangs waiting
    // for the ioredis event loop to drain.
    await redis.quit();
    console.log("\n✔ Redis connection closed.");
  }
}

// ─── Utility ──────────────────────────────────────────────────────────────────

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// ─── Run ──────────────────────────────────────────────────────────────────────

main().catch((err) => {
  console.error("Fatal error:", err);
  process.exit(1);
});

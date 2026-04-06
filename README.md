# Redis Distributed Lock — Restaurant Table Booking Demo

A production-grade Node.js/TypeScript sample demonstrating how to prevent double-bookings in a high-concurrency environment using Redis, Lua scripting, and distributed locks.

---

## The Problem

Picture a popular restaurant on a Friday night. Your booking system is running on four Node.js servers behind a load balancer, and two customers hit "Reserve Table 12" at the exact same millisecond — one on their phone, one on a laptop.

Here is what happens without a distributed lock:

1. **Server A** receives the first request. It queries the database: *"Is Table 12 free?"* The answer is yes.
2. **Server B** receives the second request. It queries the database at the same time: *"Is Table 12 free?"* The answer is also yes — because Server A hasn't written anything yet.
3. Both servers write a booking record for Table 12.
4. Two families show up at the restaurant expecting the same table.

This is the classic **race condition**, and it gets worse as you scale. A single database `SELECT FOR UPDATE` works when you have one server talking to one database. The moment you add replicas, serverless functions, or microservices, that guarantee evaporates. You need a lock that lives *outside* your application — somewhere every replica can see it.

---

## The Solution

Redis is the industry standard for distributed locking for a few reasons that are hard to argue with.

**It's single-threaded for command execution.** Redis processes commands one at a time, in order. No matter how many clients connect simultaneously, two commands targeting the same key will never truly run in parallel inside Redis. This is the physical property that makes it a reliable arbiter.

**Lua scripts run atomically.** This is the critical piece. You might think you could solve the problem with two commands: `GET` (check if the key exists) then `SET` (claim it). But there is still a gap between those two round-trips. Another process can sneak in between the GET and the SET — you've just moved the race condition, not eliminated it.

When you send a Lua script via `EVAL`, Redis executes the *entire script* as a single atomic unit. No other client command can interleave with it. The check and the claim happen in one indivisible step. That's the guarantee you need.

**TTL is a built-in dead-man's switch.** Every lock in this demo is set with an expiry time. If the server that acquired the lock crashes before it can release it, Redis automatically cleans up after a configurable window. The table doesn't stay blocked forever — it becomes bookable again once the TTL expires. No cron job, no manual cleanup, no ops intervention required.

---

## The Code Deep Dive

The acquire-lock script is relatively straightforward — it's essentially a `SET key value NX PX ttl` wrapped in Lua. The *release* script is where the interesting safety logic lives.

```lua
-- src/lockManager.ts — RELEASE_LOCK_SCRIPT
local key   = KEYS[1]
local token = ARGV[1]

if redis.call('GET', key) == token then
  return redis.call('DEL', key)
else
  return 0
end
```

The `token` is a UUID generated fresh for each booking attempt. When Process A acquires the lock, it stores its own UUID as the key's value. When it tries to release the lock, it first checks: *"Is my UUID still the value stored here?"*

Here's why that check matters. Suppose Process A is running slowly and its TTL expires. Redis automatically deletes the key. Process B immediately acquires a new lock — its UUID is now stored in Redis. A moment later, Process A finishes its work and calls `DEL` on the key. Without the token check, it would delete B's lock, leaving the table unprotected. Process C could then book the same table that B is in the middle of confirming.

With the token check, A's `DEL` is a no-op. The value stored in Redis is B's UUID, not A's, so the `if` branch doesn't execute and the function returns `0`. A gets a warning in its logs. B's lock survives intact.

This two-line `if` statement is the difference between a lock that mostly works and one that is actually safe.

---

## How to Run

### Option 1: Docker Compose (recommended — zero setup)

This spins up both Redis and the demo app in isolated containers. Redis starts first, passes a health check, and only then does the app container launch.

```bash
# Clone and enter the project
git clone https://github.com/TyRoopam9599/distributed-lock-redis-lua.git
cd distributed-lock-redis-lua

# Build the image and start both services
docker compose up --build
```

Watch the output. You'll see all three scenarios run in sequence:

- **Scenario 1** — Two sequential bookings on the same table. Both succeed because the first lock is released before the second attempt arrives.
- **Scenario 2** — Two concurrent bookings launched at the exact same millisecond via `Promise.all`. One wins the lock atomically; the other gets a clean rejection.
- **Scenario 3** — A simulated process crash. The lock is acquired but never released. After the TTL window, a second attempt succeeds automatically.

To tear everything down including the Redis volume:

```bash
docker compose down -v
```

To inspect the Redis keys while the demo is running (in a second terminal):

```bash
redis-cli -p 6380 keys "*"
redis-cli -p 6380 ttl "lock:table:T3"
```

> The host port is mapped to `6380` (not `6379`) to avoid conflicting with any Redis instance you may already have running locally.

---

### Option 2: Local Redis

If you already have Redis running on `localhost:6379`, you can run the TypeScript source directly without Docker.

**Prerequisites:** Node.js 18+, a local Redis instance.

```bash
# Install dependencies
npm install

# Copy the environment file and adjust if needed
cp .env.example .env

# Run with ts-node (development)
npm start
```

**Environment variables** (configured in `.env`):

| Variable | Default | Description |
|---|---|---|
| `REDIS_URL` | `redis://localhost:6379` | Connection URL for your Redis instance |
| `LOCK_TTL_MS` | `5000` | How long a lock lives before Redis auto-expires it (milliseconds) |

To build and run the compiled output instead:

```bash
npm run build
npm run start:prod
```

---

## Project Structure

```
.
├── src/
│   └── lockManager.ts      # Core lock logic — Lua scripts, acquire, release, demo scenarios
├── Dockerfile              # Multi-stage build: TypeScript compiler → lean runtime image
├── docker-compose.yml      # Redis + app services with healthcheck dependency ordering
├── .env.example            # Environment variable reference
├── tsconfig.json           # TypeScript compiler config
└── package.json
```

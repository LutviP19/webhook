# Hybrid Webhook System (PHP Control Plane + Go Data Plane)

A high-performance, scalable webhook system with a hybrid architecture: **PHP Control Plane**(portal, endpoint management, idempotency, outbox relay) and **Go Data Plane**(HTTP dispatcher, locking, rate limiting, circuit breaker, backoff + jitter), supported by **PostgreSQL**as source of truth, **Redis + Lua scripts**for temporary atomic state, and **RabbitMQ**for asynchronous delivery.

---

## Brief Architecture

- **Control Plane (`php-control-plane/`)**: Receive inbound events, claim idempotency in Redis, save events to PostgreSQL outbox, and manage endpoints & audit logs.
- **Data Plane (`go-dispatcher/`)**: Fetch delivery jobs, acquire delivery locks in Redis, check atomic circuit breakers & rate limits via Lua, execute HTTP requests with per-job timeouts, classify errors, calculate exponential backoff + jitter, and log results to Redis/PostgreSQL.
- **Redis Lua Guards (`go-dispatcher/redis-lua/`)**:
  - `check_dispatch.lua`: Check circuit breakers (`closed` /`half_open` /`open`) and fixed-window rate limits per endpoint.
  - `record_outcome.lua`: Records successful/failed sending and opening/closing circuit breakers atomically.
  - `release_lock.lua`: Releases delivery lock only if `owner_token` matches.

---

## Project Structure

```text
.
├── .gitignore
├── NOTES.txt
├── README.md
├── LICENSE
├── readme.md
├── go-dispatcher
│   ├── audit_logger.go
│   ├── delivery_result.go
│   ├── go.mod
│   ├── go.sum
│   ├── guard.go
│   ├── main.go
│   └── redis-lua
│       ├── check_dispatch.lua
│       ├── record_outcome.lua
│       └── release_lock.lua
├── php-control-plane
│   ├── composer.json
│   ├── composer.lock
│   ├── inbound.php
│   ├── init.php
│   ├── src
│   │   ├── Support
│   │   └── WebhookRedisGuard.php
│   └── webhook-test
│       └── index.php
└── sql
    └── webhook.sql

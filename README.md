# SLPA — Server Linux Patching Automation

An async, queue-driven control plane for applying OS patches across fleets of Linux hosts — designed to make a **non-idempotent operation safe to run at scale**, with at-least-once delivery, automatic recovery from worker failure, and a full audit trail.

**Stack:** TypeScript / Node.js workers · FastAPI control plane · BullMQ on Redis · MongoDB · React dashboard

> Open-source portfolio project, built to production standards. Scale figures in the design notes are load-tested targets, not live-customer claims.

---

## Why it exists

Patching a fleet has three properties that break naive automation:

1. **It isn't idempotent.** A job redelivered after a worker crash can re-apply a patch mid-flight and corrupt package state.
2. **Hosts fail slowly.** A hung SSH session never errors — it just pins a worker forever.
3. **The blast radius is the whole fleet.** Loop-and-run either stampedes every host at once or stalls the entire rollout on one bad node.

SLPA is built around those realities. The core idea: accept **at-least-once** delivery from the queue and make the *handler* idempotent, so every recovery mechanism (auto-retry, stall reclaim) is safe by construction.

## How it works

A rollout is fanned out into **one job per host**. A horizontally scalable pool of TypeScript workers claims jobs from Redis, runs the patch over SSH under a hard timeout, and **records completion in MongoDB before acknowledging** — so a crash at any point resolves to either a safe redo or a no-op. The control plane serves status to the React dashboard.

```mermaid
flowchart LR
    UI[React Dashboard] -->|REST| API[FastAPI Control Plane]
    API -->|fan out: one job per host| Q[(BullMQ / Redis)]
    Q --> W[TS Workers]
    W -->|SSH exec + timeout| H[Target Hosts]
    W -->|state + audit| DB[(MongoDB)]
    API -->|read status| DB
```

## Design highlights

- **Idempotency ledger** — every op carries a stable key (`rolloutId:host:opHash`); the MongoDB completion record doubles as the dedupe mechanism and the audit log.
- **Stall recovery** — BullMQ reclaims jobs whose worker died (lock not renewed) and requeues them; idempotency makes the auto-retry safe.
- **Operation timeouts** — a hung SSH session fails fast instead of holding a worker slot.
- **Rate limiting** — per-worker concurrency + a global queue limiter protect the fleet from a large-rollout stampede.
- **Serverless-ready** — the queue-first design maps 1:1 onto SQS + Lambda + DynamoDB (visibility timeout ≈ stall detection, conditional write ≈ idempotency ledger).

📐 **Full design: [SLPA-ARCHITECTURE.md](./SLPA-ARCHITECTURE.md)** — diagrams, lifecycle, decision rationale, failure-mode table, and the serverless mapping.

## Repo

| File | What it is |
|---|---|
| [`SLPA-ARCHITECTURE.md`](./SLPA-ARCHITECTURE.md) | Architecture & design notes |
| [`patch-worker.ts`](./patch-worker.ts) | Representative worker: idempotency, stall recovery, timeouts, rate limiting, graceful shutdown |

## Quickstart

```bash
# prerequisites: Node.js 20+, Redis, MongoDB
npm install

export REDIS_HOST=127.0.0.1
export MONGO_URL="mongodb://127.0.0.1:27017"
export CONCURRENCY=10

npm run worker        # start a worker
```

```ts
// enqueue a rollout from the control plane
import { enqueueRollout } from "./patch-worker";
await enqueueRollout("rollout-2026-06-01", ["host-a", "host-b"], ["openssl", "curl"]);
```

## Roadmap

- [ ] Serverless deployment target (SQS + Lambda) alongside the self-managed queue
- [ ] Backstage / IDP service catalog entry
- [ ] Eval-gated patch templates per OS family

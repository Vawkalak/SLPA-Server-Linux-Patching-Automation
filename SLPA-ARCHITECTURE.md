# SLPA — Server Linux Patching Automation

**Architecture & Design Notes**

SLPA is an async, queue-driven control plane for applying OS patches across fleets of Linux hosts. It exists to make a fundamentally *unsafe-to-repeat* operation — patching a live server — safe to run at scale, with at-least-once delivery, automatic recovery from worker failure, and a full audit trail.

Stack: **TypeScript / Node.js** workers, a **FastAPI** control plane, **BullMQ on Redis** for the job queue, **MongoDB** for job/audit state, and a **React** operator dashboard.

> Status: open-source portfolio project, built to production standards. Scale figures below are design targets validated under load testing, not live-customer claims.

---

## 1. Problem statement

Patching a fleet has three properties that make it hard:

1. **It is not idempotent by nature.** Re-running a patch operation mid-flight — because a worker died and the job was redelivered — can corrupt package state. The system must *make* it idempotent.
2. **Targets fail in slow, ambiguous ways.** A hung SSH session doesn't error; it just never returns, silently holding a job open.
3. **The blast radius is the whole fleet.** A naive "loop over hosts and run" either hammers everything at once or stalls the entire rollout when one host misbehaves.

SLPA is designed around those three realities rather than around the happy path.

---

## 2. High-level architecture

```mermaid
flowchart LR
    UI[React Dashboard] -->|REST| API[FastAPI Control Plane]
    API -->|enqueue rollout - fan out per host| Q[(BullMQ / Redis)]
    Q -->|claim job| W1[TS Worker]
    Q -->|claim job| W2[TS Worker]
    Q -->|claim job| W3[TS Worker]
    W1 -->|SSH exec| H1[Target Host]
    W2 -->|SSH exec| H2[Target Host]
    W3 -->|SSH exec| H3[Target Host]
    W1 -->|state + audit| DB[(MongoDB)]
    W2 --> DB
    W3 --> DB
    API -->|read status| DB
    Q -.->|stalled-job detection| Q
```

A **rollout** submitted through the dashboard is fanned out by the control plane into one **job per host**. Jobs land in Redis; a horizontally scalable pool of TypeScript workers claims them, runs the patch over SSH, and records outcome in MongoDB before acknowledging. The control plane reads status back from MongoDB for the dashboard.

---

## 3. Components

| Component | Responsibility | Why this choice |
|---|---|---|
| **FastAPI control plane** | Auth, rollout API, fan-out to per-host jobs, status reads | Thin, typed, easy to host as a container or behind a function; keeps orchestration logic out of workers |
| **BullMQ / Redis** | Durable job queue, retries, backoff, stalled-job detection, concurrency + rate limiting | Mature Node-native queue; gives at-least-once delivery and stall recovery without building it by hand |
| **TS workers** | Claim job → execute patch over SSH → record state → ack | Stateless and horizontally scalable; all correctness lives in idempotent handlers |
| **MongoDB** | Per-operation state, completion records, full audit log | Flexible per-host result documents; the completion record *is* the idempotency ledger |
| **React dashboard** | Submit rollouts, watch queue depth / per-host progress, drill into failures | Operator visibility is a first-class requirement, not an afterthought |

---

## 4. Job lifecycle

```mermaid
sequenceDiagram
    participant API as Control Plane
    participant Q as BullMQ/Redis
    participant W as Worker
    participant DB as MongoDB
    participant H as Host

    API->>Q: add job {rolloutId, host, op, idempotencyKey}
    W->>Q: claim job (lock acquired)
    W->>DB: lookup idempotencyKey
    alt already completed
        DB-->>W: completed
        W->>Q: ack (no-op) ✅ safe retry
    else not done
        W->>DB: mark in_progress
        W->>H: SSH exec patch (with timeout)
        H-->>W: result / timeout / crash
        W->>DB: write completion BEFORE ack
        W->>Q: ack
    end
```

The critical ordering: **completion is written to MongoDB before the job is acknowledged.** If the worker dies after the SSH op but before the DB write, the job is redelivered and re-run (safe — the op may not have committed). If it dies after the DB write but before ack, the redelivery hits the idempotency check and becomes a no-op.

---

## 5. Key design decisions

### 5.1 At-least-once + idempotency (instead of chasing exactly-once)
Distributed exactly-once delivery is effectively a myth across process/network failure. SLPA accepts **at-least-once** from the queue and makes the *handler* idempotent instead:

- Every operation carries a **stable idempotency key** (`rolloutId:host:opHash`), assigned at fan-out so a retry reuses it.
- The handler does **check-and-skip**: if a completion record exists for the key, it acks without re-executing.
- Completion is recorded via a **conditional write** (unique key), so two concurrent deliveries can't both "win."

This is the single most important property in the system, and it's what makes every other recovery mechanism safe.

### 5.2 Stall detection over hopeful timeouts
A worker that OOMs or loses its host mid-job leaves the job `active` forever unless something reclaims it. SLPA tunes BullMQ's **`stalledInterval`** and **`maxStalledCount`** so a job whose worker stops renewing its lock is detected and requeued automatically — and because handlers are idempotent, that auto-retry is safe.

### 5.3 Operation timeouts for the "hung, not failed" case
SSH to an unhealthy host can hang indefinitely. Each operation runs under an **`AbortController` + timeout race**, so a hung connection *fails fast* (and becomes a normal, bounded retry) instead of silently pinning a worker slot.

### 5.4 Rate limiting + concurrency as fleet protection
Two limits, for two different reasons:
- **Per-worker concurrency** caps in-flight SSH sessions per process.
- **Queue-level limiter** (`max` jobs / `duration`) caps *global* throughput so a 5,000-host rollout doesn't open 5,000 simultaneous connections or saturate a shared bastion.

### 5.5 MongoDB as the idempotency ledger + audit trail
Job state isn't just bookkeeping — the completion documents *are* the dedupe mechanism and the compliance audit log (who patched what, when, with what result). One store, two jobs done well.

---

## 6. Failure modes

| Failure | What happens | How SLPA handles it |
|---|---|---|
| Worker OOM / crash mid-job | Job stuck `active`, lock stops renewing | Stalled-job detection requeues; idempotency makes the retry a no-op or safe redo |
| Hung SSH to a host | Operation never returns | Operation timeout aborts → bounded retry with backoff |
| Job redelivered after success | At-least-once duplicate | Idempotency check → ack without re-executing |
| Poison job (always fails) | Burns retries | `attempts` + exponential backoff, then moved to a **failed/DLQ** set for inspection — never blocks the queue |
| Queue backpressure / spike | Depth climbs | Horizontal worker scale-out; global limiter protects targets; depth + active-job-age alerts fire early |

---

## 7. Scaling characteristics

- **Workers are stateless** → scale horizontally; throughput is `workers × concurrency`, bounded by the global limiter.
- **Redis** is the throughput ceiling; jobs are small (IDs + op descriptor, not payloads), keeping memory and bandwidth low.
- **Fan-out per host** means progress and failure are tracked at host granularity — a partial rollout is fully observable and resumable.
- **Backpressure is explicit**: the limiter is the throttle, queue depth is the signal.

---

## 8. Serverless mapping

SLPA's design translates almost 1:1 onto managed/serverless primitives — the failure-handling concepts have direct analogues, which is the point of building it queue-first:

| SLPA (self-managed) | AWS serverless equivalent | Notes |
|---|---|---|
| FastAPI control plane | API Gateway + Lambda (or Cloud Run) | Stateless; container image deploy |
| BullMQ on Redis | **SQS** (FIFO for ordering/dedupe) | At-least-once is native |
| `stalledInterval` / lock renewal | **SQS visibility timeout** | A consumer that dies releases the message back after timeout — the same stall-recovery pattern |
| `maxStalledCount` / `attempts` | **`maxReceiveCount` → DLQ** | Poison-job isolation |
| Worker pool + concurrency | Lambda consumers + **reserved/max concurrency**; SQS partial batch failures | Concurrency cap = fleet protection |
| MongoDB completion record | DynamoDB **conditional write** (`attribute_not_exists`) | Idempotency ledger with atomic dedupe |
| Queue-level limiter | SQS max concurrency / Lambda reserved concurrency | Global throughput throttle |
| React dashboard | Next.js on Vercel (edge) | — |

The headline: **SQS visibility timeout is the serverless version of BullMQ stall detection, and a DynamoDB conditional write is the serverless version of the Mongo idempotency ledger.** The architecture doesn't change — only where the primitives are managed.

---

## 9. Security & secrets (brief)
- SSH credentials are never logged and are scoped to least-privilege patching accounts.
- Workers pull short-lived credentials from a secrets manager rather than baking keys into images.
- Every operation is attributed in the audit log for traceability.

---

## 10. Observability
- **Metrics:** queue depth, active-job age, retry rate, per-host success/failure, op duration.
- **Alerting:** active-job age and queue depth thresholds surface a stall in minutes rather than via a stuck rollout.
- The dashboard is the operator's single pane; the audit log is the system of record.

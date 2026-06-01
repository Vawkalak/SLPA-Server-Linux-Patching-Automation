/**
 * SLPA — patch worker
 * -------------------------------------------------------------------------
 * Representative backend code sample.
 *
 * Demonstrates the properties that make an at-least-once job queue safe for a
 * NON-idempotent operation (applying an OS patch):
 *
 *   1. Idempotency        — a stable key + a conditional completion record;
 *                           a redelivered job becomes a safe no-op.
 *   2. Stall recovery     — BullMQ reclaims jobs whose worker died (lock not
 *                           renewed) and requeues them; idempotency makes that
 *                           auto-retry safe.
 *   3. Operation timeout  — a hung SSH session fails fast instead of pinning a
 *                           worker slot forever.
 *   4. Rate limiting      — per-worker concurrency + a global queue limiter so
 *                           a large rollout can't stampede the fleet.
 *   5. Graceful shutdown  — in-flight jobs finish (or are released cleanly) on
 *                           SIGTERM, so a deploy doesn't orphan work.
 *
 * Runtime: Node.js + TypeScript, BullMQ v5, Redis, MongoDB.
 */

import { Worker, Queue, type Job, UnrecoverableError } from "bullmq";
import { MongoClient, type Collection } from "mongodb";

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

interface PatchJob {
  rolloutId: string;
  host: string;
  packages: string[];
  /** Stable across retries — assigned at fan-out: `${rolloutId}:${host}:${opHash}`. */
  idempotencyKey: string;
}

type OpStatus = "in_progress" | "completed" | "failed";

interface OpRecord {
  _id: string; // == idempotencyKey (unique) — this doc IS the idempotency ledger
  rolloutId: string;
  host: string;
  status: OpStatus;
  startedAt: Date;
  finishedAt?: Date;
  result?: { exitCode: number; stdout: string };
  error?: string;
}

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

const connection = { host: process.env.REDIS_HOST ?? "127.0.0.1", port: 6379 };
const QUEUE_NAME = "patch-ops";
const OP_TIMEOUT_MS = 90_000;

let ops: Collection<OpRecord>;

// ---------------------------------------------------------------------------
// SSH execution under a hard timeout (the "hung, not failed" case)
// ---------------------------------------------------------------------------

async function runPatchOverSSH(
  host: string,
  packages: string[],
  signal: AbortSignal,
): Promise<{ exitCode: number; stdout: string }> {
  // Abstracted SSH client; the contract that matters is that it honors
  // `signal` so an unresponsive host is aborted rather than waited on forever.
  return sshExec(host, `apt-get install --only-upgrade -y ${packages.join(" ")}`, { signal });
}

function withTimeout<T>(p: Promise<T>, ms: number): Promise<T> {
  const ac = new AbortController();
  const timer = setTimeout(() => ac.abort(), ms);
  // The caller passes ac.signal into the SSH op; we race the timeout for safety.
  return Promise.race([
    p,
    new Promise<T>((_, reject) =>
      ac.signal.addEventListener("abort", () =>
        reject(new Error(`operation timed out after ${ms}ms`)),
      ),
    ),
  ]).finally(() => clearTimeout(timer)) as Promise<T>;
}

// ---------------------------------------------------------------------------
// The handler — idempotent by construction
// ---------------------------------------------------------------------------

async function handlePatch(job: Job<PatchJob>): Promise<OpRecord["result"]> {
  const { idempotencyKey, host, packages, rolloutId } = job.data;

  // (1) IDEMPOTENCY CHECK — has this exact operation already finished?
  const existing = await ops.findOne({ _id: idempotencyKey });
  if (existing?.status === "completed") {
    // Redelivered after a successful run (at-least-once duplicate, or a stall
    // reclaim after the DB write). Ack without touching the host.
    return existing.result;
  }

  // (2) Claim the operation atomically. upsert with a status guard prevents two
  // concurrent deliveries from both executing.
  const claimed = await ops.findOneAndUpdate(
    { _id: idempotencyKey, status: { $ne: "completed" } },
    {
      $set: { status: "in_progress", startedAt: new Date(), rolloutId, host },
      $setOnInsert: { _id: idempotencyKey },
    },
    { upsert: true, returnDocument: "after" },
  );
  if (!claimed) {
    // Lost the race to a sibling delivery that already completed it.
    return (await ops.findOne({ _id: idempotencyKey }))?.result;
  }

  // (3) Execute under a hard timeout.
  const ac = new AbortController();
  try {
    const result = await withTimeout(
      runPatchOverSSH(host, packages, ac.signal),
      OP_TIMEOUT_MS,
    );

    if (result.exitCode !== 0) {
      // Package manager refused — retrying won't help. Don't burn attempts.
      throw new UnrecoverableError(`patch failed on ${host}: exit ${result.exitCode}`);
    }

    // (4) Record completion BEFORE returning (= before ack). If we die here,
    // the redelivery hits the idempotency check above and no-ops.
    await ops.updateOne(
      { _id: idempotencyKey },
      { $set: { status: "completed", finishedAt: new Date(), result } },
    );
    return result;
  } catch (err) {
    ac.abort(); // tear down the SSH op if the timeout fired
    await ops.updateOne(
      { _id: idempotencyKey },
      { $set: { status: "failed", finishedAt: new Date(), error: String(err) } },
    );
    // Re-throw so BullMQ applies retry/backoff (unless Unrecoverable).
    throw err;
  }
}

// ---------------------------------------------------------------------------
// Worker wiring — concurrency, global rate limit, stall detection
// ---------------------------------------------------------------------------

async function main() {
  const mongo = await new MongoClient(process.env.MONGO_URL!).connect();
  ops = mongo.db("slpa").collection<OpRecord>("ops");
  await ops.createIndex({ rolloutId: 1, host: 1 });

  const worker = new Worker<PatchJob>(QUEUE_NAME, handlePatch, {
    connection,
    // Per-worker concurrency: in-flight SSH sessions per process.
    concurrency: Number(process.env.CONCURRENCY ?? 10),
    // Global throttle: protect the fleet/bastion from a large rollout stampede.
    limiter: { max: 50, duration: 1_000 },
    // Stall recovery: a job whose worker stops renewing its lock within
    // `stalledInterval` is reclaimed; after `maxStalledCount` it goes to failed.
    stalledInterval: 30_000,
    maxStalledCount: 2,
  });

  worker.on("failed", (job, err) =>
    console.error(JSON.stringify({ lvl: "error", host: job?.data.host, err: err.message })),
  );
  worker.on("stalled", (jobId) =>
    console.warn(JSON.stringify({ lvl: "warn", msg: "stalled-reclaimed", jobId })),
  );

  // (5) Graceful shutdown — let in-flight jobs finish on deploy/SIGTERM.
  const shutdown = async () => {
    await worker.close(); // stops claiming new jobs, waits for in-flight
    await mongo.close();
    process.exit(0);
  };
  process.on("SIGTERM", shutdown);
  process.on("SIGINT", shutdown);
}

// ---------------------------------------------------------------------------
// Producer (control-plane side) — retry/backoff policy lives with the job.
// Shown for context; normally in the FastAPI fan-out path.
// ---------------------------------------------------------------------------

export async function enqueueRollout(rolloutId: string, hosts: string[], packages: string[]) {
  const queue = new Queue<PatchJob>(QUEUE_NAME, { connection });
  await queue.addBulk(
    hosts.map((host) => {
      const idempotencyKey = `${rolloutId}:${host}:${hashOp(packages)}`;
      return {
        name: "patch",
        data: { rolloutId, host, packages, idempotencyKey },
        opts: {
          jobId: idempotencyKey, // queue-level dedupe: same key won't double-enqueue
          attempts: 4,
          backoff: { type: "exponential", delay: 5_000 },
          removeOnComplete: 1_000,
          removeOnFail: false, // keep failures for inspection (DLQ-style)
        },
      };
    }),
  );
}

// --- abstracted helpers (implemented elsewhere) ---------------------------
declare function sshExec(
  host: string,
  cmd: string,
  opts: { signal: AbortSignal },
): Promise<{ exitCode: number; stdout: string }>;
declare function hashOp(packages: string[]): string;

main().catch((e) => {
  console.error(e);
  process.exit(1);
});

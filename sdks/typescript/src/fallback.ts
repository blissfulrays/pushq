// The fallback store: tasks that couldn't be created because pushq was down
// are saved as records (format v1, shared by every pushq SDK) and sent later
// by the flusher.
import {
  couldHaveReached, describeError, isDeferrable, PushqError,
} from "./errors.js";
import { sha256Hex } from "./sha256.js";
import { randomHex, type FallbackStore } from "./store.js";
import type { Task } from "./types.js";

/** What callbacks get to know about a stored record (never the task body). */
export interface FallbackRecordInfo {
  queue: string;
  taskId: string;
  savedAt: Date;
  /** Create attempts made so far. */
  attempts: number;
  /** The record's store key. */
  key: string;
}

/** The `fallback` option of {@link PushqOptions}. */
export interface FallbackOptions {
  /** Where deferred tasks are kept: DirectoryStore, S3Store, or your own {@link FallbackStore}. */
  store: FallbackStore;
  /** Records older than this are dropped (`onDropped(info, "max_age")`). Default 24h. */
  maxAgeMs?: number;
  /**
   * How often the background flusher looks for records while idle. Default
   * 60_000; 0 = only at startup, after a deferral, and on {@link Pushq.flush}.
   */
  pollIntervalMs?: number;
  /**
   * A record that may already have been created is checked with a GET
   * before it is resent, once it is older than this. Default 50 minutes.
   */
  dedupCheckAfterMs?: number;
  /** Run the background flusher (timers never keep the process alive). Default true. */
  autoFlush?: boolean;
  /** A task was saved instead of created. */
  onDeferred?: (info: FallbackRecordInfo, error: unknown) => void;
  /**
   * A saved task was created, or found already created (`alreadyExisted`;
   * `task` is null if it couldn't be fetched).
   */
  onDelivered?: (info: FallbackRecordInfo, task: Task | null, alreadyExisted: boolean) => void;
  /** A saved task was removed without being created: "expired", "max_age" or "rejected: <code>". */
  onDropped?: (info: FallbackRecordInfo, reason: string, error: unknown | null) => void;
  /** A store or flusher problem (also: invalid records, 401/403 while flushing). */
  onError?: (error: unknown) => void;
}

/** Result of {@link Pushq.enqueue}. */
export type EnqueueResult =
  | { status: "created"; taskId: string; task: Task; error: null }
  /** Saved in the fallback store; it is sent when pushq is back. */
  | { status: "deferred"; taskId: string; task: null; error: unknown };

/** One item of {@link Pushq.enqueueTasks}, in input order. */
export type EnqueueBatchResult =
  | { index: number; status: "created"; taskId: string; task: Task; error: null }
  | { index: number; status: "deferred"; taskId: string; task: null; error: unknown }
  /** pushq rejected this item (not saved). */
  | { index: number; status: "error"; taskId: string; task: null; error: { code: string; detail: string } };

/** Result of one flush pass. */
export interface FlushReport {
  delivered: number;
  dropped: number;
  /** Records left in the store from this pass's listing. */
  remaining: number;
  errors: number;
}

/** Fallback record format v1 (the same JSON in every pushq SDK). */
export interface FallbackRecordV1 {
  v: 1;
  /** The client's base URL, without a trailing slash. */
  base_url: string;
  queue: string;
  task_id: string;
  /** The JSON body to POST to /v1/queues/{queue}/tasks (wire format). */
  request: Record<string, unknown>;
  saved_at: string;
  may_have_applied: boolean;
  attempts: number;
  last_error: string;
  [unknown: string]: unknown;
}

/** The store key of a record: first 32 hex chars of SHA-256(base_url \n queue \n task_id). */
export function recordKey(baseUrl: string, queue: string, taskId: string): string {
  return sha256Hex(`${baseUrl}\n${queue}\n${taskId}`).slice(0, 32);
}

/**
 * A copy of a wire create request with relative timing made absolute
 * (`delay_seconds` -> `schedule_time`, `expire_after_seconds` -> `expires_at`,
 * from `firstAttemptAt`), so a late replay keeps the caller's intent.
 */
export function absoluteTiming(request: Record<string, unknown>, firstAttemptAt: number): Record<string, unknown> {
  const out = { ...request };
  if (typeof out.delay_seconds === "number") {
    out.schedule_time = new Date(firstAttemptAt + out.delay_seconds * 1000).toISOString();
  }
  if (typeof out.expire_after_seconds === "number") {
    out.expires_at = new Date(firstAttemptAt + out.expire_after_seconds * 1000).toISOString();
  }
  delete out.delay_seconds;
  delete out.expire_after_seconds;
  return out;
}

/** Serializes a record as UTF-8 JSON. */
export function encodeRecord(rec: FallbackRecordV1): Uint8Array {
  return new TextEncoder().encode(JSON.stringify(rec));
}

/** Parses a record; throws on invalid JSON, a missing field, or `v` other than 1. */
export function decodeRecord(data: Uint8Array | string): FallbackRecordV1 {
  const v = JSON.parse(typeof data === "string" ? data : new TextDecoder().decode(data));
  if (!v || typeof v !== "object" || Array.isArray(v)) throw new Error("pushq: fallback record is not an object");
  if (v.v !== 1) throw new Error(`pushq: unsupported fallback record version ${JSON.stringify(v.v)}`);
  for (const f of ["base_url", "queue", "task_id", "saved_at"]) {
    if (typeof v[f] !== "string") throw new Error(`pushq: fallback record has no ${f}`);
  }
  if (Number.isNaN(Date.parse(v.saved_at))) throw new Error("pushq: fallback record has an invalid saved_at");
  if (!v.request || typeof v.request !== "object" || Array.isArray(v.request)) {
    throw new Error("pushq: fallback record has no request");
  }
  v.may_have_applied = v.may_have_applied === true;
  v.attempts = typeof v.attempts === "number" ? v.attempts : 0;
  v.last_error = typeof v.last_error === "string" ? v.last_error : "";
  return v;
}

/** @internal How the flusher talks to pushq: one attempt per call. */
export interface FlushTransport {
  base: string;
  post(queue: string, body: Record<string, unknown>): Promise<Task>;
  get(queue: string, id: string): Promise<Task>;
}

const LEASE_MS = 60_000;
const MAX_PER_PASS = 500;
const FIRST_RETRY_MS = 1_000;

type Outcome = "delivered" | "dropped" | "kept" | "stop" | "stopDeferrable";

/** @internal The fallback machinery of one client. */
export class Fallback {
  readonly store: FallbackStore;
  /** This client's lock owner id. */
  readonly owner = randomHex(8);
  private readonly maxAgeMs: number;
  private readonly pollMs: number;
  private readonly dedupMs: number;
  private readonly autoFlush: boolean;
  private chain: Promise<unknown> = Promise.resolve();
  private timer?: ReturnType<typeof setTimeout>;
  private timerAt = Infinity;
  private backoffMs = 0;
  private closed = false;

  constructor(private readonly opts: FallbackOptions, private readonly t: FlushTransport) {
    if (!opts?.store) throw new Error("pushq: fallback.store is required");
    this.store = opts.store;
    this.maxAgeMs = opts.maxAgeMs ?? 24 * 3600_000;
    this.pollMs = opts.pollIntervalMs ?? 60_000;
    this.dedupMs = opts.dedupCheckAfterMs ?? 50 * 60_000;
    this.autoFlush = opts.autoFlush ?? true;
    this.schedule(0); // startup recovery
  }

  /** Builds and saves the record of a failed create; returns its key. */
  async save(queue: string, request: Record<string, unknown>, firstAttemptAt: number, error: unknown,
    mayHaveApplied: boolean, attempts: number): Promise<{ key: string; info: FallbackRecordInfo }> {
    const taskId = request.task_id as string;
    const rec: FallbackRecordV1 = {
      v: 1,
      base_url: this.t.base,
      queue,
      task_id: taskId,
      request: absoluteTiming(request, firstAttemptAt),
      saved_at: new Date().toISOString(),
      may_have_applied: mayHaveApplied,
      attempts,
      last_error: describeError(error),
    };
    const key = recordKey(this.t.base, queue, taskId);
    await this.store.put(key, encodeRecord(rec));
    return { key, info: infoOf(rec, key) };
  }

  /** Reports a deferral and makes the background flusher try again soon. */
  deferred(info: FallbackRecordInfo, error: unknown): void {
    call(this.opts.onDeferred, info, error);
    if (this.backoffMs === 0) {
      this.backoffMs = FIRST_RETRY_MS;
      this.schedule(FIRST_RETRY_MS);
    }
  }

  error(err: unknown): void {
    call(this.opts.onError, err);
  }

  flush(): Promise<FlushReport> {
    return this.enqueuePass(false).then((r) => r.report);
  }

  async close(): Promise<void> {
    this.closed = true;
    this.clearTimer();
    await this.chain;
  }

  // --- scheduling ---

  private enqueuePass(background: boolean): Promise<{ report: FlushReport; stoppedDeferrable: boolean }> {
    const p = this.chain.then(() => this.pass(background));
    this.chain = p.catch(() => {});
    return p;
  }

  private schedule(delayMs: number): void {
    if (!this.autoFlush || this.closed) return;
    const at = Date.now() + delayMs;
    if (this.timer !== undefined && this.timerAt <= at) return;
    this.clearTimer();
    this.timerAt = at;
    this.timer = setTimeout(() => {
      this.timer = undefined;
      this.timerAt = Infinity;
      this.enqueuePass(true).then((r) => this.afterBackground(r), () => {});
    }, delayMs);
    (this.timer as { unref?: () => void }).unref?.();
  }

  private clearTimer(): void {
    if (this.timer !== undefined) clearTimeout(this.timer);
    this.timer = undefined;
    this.timerAt = Infinity;
  }

  private afterBackground(r: { report: FlushReport; stoppedDeferrable: boolean }): void {
    if (this.closed) return;
    if (r.stoppedDeferrable && r.report.remaining > 0) {
      const cap = this.pollMs > 0 ? this.pollMs : 60_000;
      this.backoffMs = this.backoffMs === 0 ? FIRST_RETRY_MS : Math.min(this.backoffMs * 2, cap);
      this.schedule(this.backoffMs);
      return;
    }
    this.backoffMs = 0;
    if (this.pollMs > 0) this.schedule(this.pollMs);
  }

  // --- one pass ---

  private async pass(background: boolean): Promise<{ report: FlushReport; stoppedDeferrable: boolean }> {
    const report: FlushReport = { delivered: 0, dropped: 0, remaining: 0, errors: 0 };
    let keys: string[];
    try {
      keys = await this.store.list();
    } catch (err) {
      this.error(err);
      report.errors++;
      return { report, stoppedDeferrable: false };
    }
    let stoppedDeferrable = false;
    for (let i = 0; i < keys.length && i < MAX_PER_PASS; i++) {
      if (background && this.closed) break;
      const out = await this.processOne(keys[i], report);
      if (out === "delivered") report.delivered++;
      else if (out === "dropped") report.dropped++;
      else if (out === "stop") break;
      else if (out === "stopDeferrable") {
        stoppedDeferrable = true;
        break;
      }
    }
    report.remaining = keys.length - report.delivered - report.dropped;
    return { report, stoppedDeferrable };
  }

  private async processOne(key: string, report: FlushReport): Promise<Outcome> {
    const { store, owner } = this;
    try {
      if (!(await store.tryClaim(key, owner, LEASE_MS))) return "kept";
    } catch (err) {
      this.error(err);
      report.errors++;
      return "kept";
    }
    let deleted = false;
    const remove = async () => {
      await store.delete(key);
      deleted = true;
    };
    try {
      const data = await store.get(key);
      if (!data) return "kept";
      let rec: FallbackRecordV1;
      try {
        rec = decodeRecord(data);
      } catch (err) {
        this.error(Object.assign(new Error(`pushq: skipping fallback record ${key}: ${(err as Error).message}`),
          { cause: err }));
        report.errors++;
        return "kept";
      }
      if (rec.base_url !== this.t.base) return "kept";
      const info = infoOf(rec, key);
      const now = Date.now();

      const expires = rec.request.expires_at;
      if (typeof expires === "string" && Date.parse(expires) <= now) {
        await remove();
        call(this.opts.onDropped, info, "expired", null);
        return "dropped";
      }
      if (now - Date.parse(rec.saved_at) > this.maxAgeMs) {
        await remove();
        call(this.opts.onDropped, info, "max_age", null);
        return "dropped";
      }

      const failed = async (err: unknown): Promise<Outcome> => {
        if (isDeferrable(err)) {
          rec.attempts += 1;
          rec.last_error = describeError(err);
          rec.may_have_applied = rec.may_have_applied || couldHaveReached(err);
          try {
            await store.put(key, encodeRecord(rec));
          } catch (storeErr) {
            this.error(storeErr);
            report.errors++;
          }
          return "stopDeferrable"; // pushq is down: don't hammer it
        }
        if (err instanceof PushqError && err.status >= 400 && err.status < 500
          && err.status !== 401 && err.status !== 403) {
          await remove();
          call(this.opts.onDropped, info, `rejected: ${err.code}`, err);
          return "dropped";
        }
        // 401/403 (a configuration problem) and anything unexpected: keep it.
        this.error(err);
        report.errors++;
        return "stop";
      };

      if (rec.may_have_applied && now - Date.parse(rec.saved_at) > this.dedupMs) {
        try {
          const task = await this.t.get(rec.queue, rec.task_id);
          await remove();
          call(this.opts.onDelivered, info, task, true);
          return "delivered";
        } catch (err) {
          if (!(err instanceof PushqError && err.status === 404)) return await failed(err);
        }
      }

      let task: Task;
      try {
        task = await this.t.post(rec.queue, rec.request);
      } catch (err) {
        if (err instanceof PushqError && err.status === 409 && err.code === "already_exists") {
          let existing: Task | null = null;
          try {
            existing = await this.t.get(rec.queue, rec.task_id);
          } catch {
            // Still created; report it without the task.
          }
          await remove();
          call(this.opts.onDelivered, info, existing, true);
          return "delivered";
        }
        return await failed(err);
      }
      await remove();
      call(this.opts.onDelivered, info, task, false);
      return "delivered";
    } catch (err) {
      // A store error mid-record; the record stays for a later pass.
      this.error(err);
      report.errors++;
      return "kept";
    } finally {
      if (!deleted) {
        try {
          await store.release(key, owner);
        } catch (err) {
          this.error(err);
        }
      }
    }
  }
}

function infoOf(rec: FallbackRecordV1, key: string): FallbackRecordInfo {
  return { queue: rec.queue, taskId: rec.task_id, savedAt: new Date(rec.saved_at), attempts: rec.attempts, key };
}

/** Calls a user callback, ignoring anything it throws or rejects with. */
function call<A extends unknown[]>(fn: ((...args: A) => unknown) | undefined, ...args: A): void {
  if (!fn) return;
  try {
    const r = fn(...args);
    if (r && typeof (r as Promise<unknown>).then === "function") (r as Promise<unknown>).then(undefined, () => {});
  } catch {
    // Callbacks can't break the client.
  }
}

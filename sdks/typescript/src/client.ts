import type {
  Attempt, BatchResult, CountQueuesParams, CreateTaskOptions, CreateTasksOptions, ListQueuesParams,
  ListTasksParams, Page, Queue, QueueConfig, QueueCounts, QueuePatch, QueueStats, RequestOptions, Task,
  TaskCreate,
} from "./types.js";
import {
  couldHaveReached, isDeferrable, isNotSent, markTransport, PushqError, RETRYABLE_STATUSES,
} from "./errors.js";
import {
  Fallback, type EnqueueBatchResult, type EnqueueResult, type FallbackOptions, type FallbackRecordInfo,
  type FlushReport,
} from "./fallback.js";
import { uuidv7 } from "./uuid.js";
import {
  attemptFromWire, batchResultFromWire, queueConfigToWire, queueCountsFromWire, queueFromWire,
  statsFromWire, taskCreateToWire, taskFromWire,
} from "./wire.js";

export { PushqError };

/** The hosted pushq API, used when no baseUrl is given. */
export const DEFAULT_BASE_URL = "https://api.pushqueue.dev";

/**
 * How the client retries calls that failed because of pushq or the network
 * (not the task-delivery {@link RetryConfig} of a queue or task).
 */
export interface ClientRetryOptions {
  /** Total time budget for a call and its retries, in ms. Default 30_000; 0 disables retries. */
  maxElapsedMs?: number;
  /** First backoff cap in ms; doubles per retry, with full jitter. Default 500. */
  initialDelayMs?: number;
  /** Largest backoff cap in ms. Default 10_000. */
  maxDelayMs?: number;
}

export interface PushqOptions {
  /**
   * Your pushq server, e.g. "http://localhost:8080" when self-hosting.
   * Defaults to the hosted API, {@link DEFAULT_BASE_URL}.
   */
  baseUrl?: string;
  apiKey?: string;
  /** Per-request (per-attempt) timeout in ms. Default 30_000. */
  timeoutMs?: number;
  /** Custom fetch (tests, polyfills). Defaults to globalThis.fetch. */
  fetch?: typeof fetch;
  /**
   * Automatic retries of failed calls; on by default. `false` (or
   * `{ maxElapsedMs: 0 }`) turns them off.
   */
  retry?: ClientRetryOptions | false;
  /**
   * Opt-in fallback store: {@link Pushq.enqueue} saves a task there when
   * pushq is unreachable or failing (after retries) and sends it later.
   */
  fallback?: FallbackOptions;
}

/**
 * "full": retry on transport errors, 429, 500, 502, 503, 504.
 * "notSent": retry only when the request never reached the server
 * (connection refused, DNS failure) and on 429.
 */
type RetryPolicy = "full" | "notSent";

interface CallOptions {
  signal?: AbortSignal;
  policy?: RetryPolicy;
  /** false: a single attempt, whatever the client's retry option. */
  retry?: boolean;
  /** Set to true when an earlier failed attempt may have reached the server. */
  tracker?: Tracker;
}

interface Tracker {
  maybeApplied: boolean;
  /** Attempts made so far. */
  attempts?: number;
}

type Outcome =
  | { ok: true; data: any }
  | { ok: false; error: unknown; status?: number; retryAfterMs?: number; notSent?: boolean };

export class Pushq {
  private readonly base: string;
  private readonly apiKey?: string;
  private readonly timeoutMs: number;
  private readonly fetchFn: typeof fetch;
  private readonly retry?: Required<ClientRetryOptions>;
  private readonly fallback?: Fallback;

  constructor(opts: PushqOptions = {}) {
    this.base = (opts.baseUrl?.trim() || DEFAULT_BASE_URL).replace(/\/+$/, "");
    this.apiKey = opts.apiKey;
    this.timeoutMs = opts.timeoutMs ?? 30_000;
    this.fetchFn = opts.fetch ?? globalThis.fetch;
    if (!this.fetchFn) throw new Error("pushq: no fetch available; pass options.fetch");
    if (opts.retry !== false) {
      const r = {
        maxElapsedMs: opts.retry?.maxElapsedMs ?? 30_000,
        initialDelayMs: opts.retry?.initialDelayMs ?? 500,
        maxDelayMs: opts.retry?.maxDelayMs ?? 10_000,
      };
      if (r.maxElapsedMs > 0) this.retry = r;
    }
    if (opts.fallback) {
      this.fallback = new Fallback(opts.fallback, {
        base: this.base,
        post: async (queue, body) => taskFromWire(await this.request("POST", `/v1/queues/${enc(queue)}/tasks`, body,
          { retry: false })),
        get: async (queue, id) => taskFromWire(await this.request("GET", `/v1/queues/${enc(queue)}/tasks/${enc(id)}`,
          undefined, { retry: false })),
      });
    }
  }

  // --- queues ---

  /** Create or replace queue config (idempotent; never changes run state). */
  async upsertQueue(name: string, cfg: QueueConfig = {}, opts: RequestOptions = {}): Promise<Queue> {
    return queueFromWire(await this.request("PUT", `/v1/queues/${enc(name)}`, queueConfigToWire(cfg), { signal: opts.signal }));
  }

  /** Create a queue; rejects with already_exists if present. */
  async createQueue(name: string, cfg: QueueConfig = {}, opts: RequestOptions = {}): Promise<Queue> {
    const tracker = { maybeApplied: false };
    try {
      return queueFromWire(await this.request("POST", `/v1/queues`, { name, ...queueConfigToWire(cfg) },
        { signal: opts.signal, tracker }));
    } catch (err) {
      // A retry hit 409: an earlier attempt created the queue but its response was lost.
      if (tracker.maybeApplied && isCode(err, "already_exists")) {
        return this.recover(err, () => this.getQueue(name, opts), opts.signal);
      }
      throw err;
    }
  }

  async getQueue(name: string, opts: RequestOptions = {}): Promise<Queue> {
    return queueFromWire(await this.request("GET", `/v1/queues/${enc(name)}`, undefined, { signal: opts.signal }));
  }

  /**
   * Update only the provided fields (can set state, including "disabled").
   * `rateLimitOverride` sets a temporary rate; `null` clears it, omitted leaves it.
   */
  async patchQueue(name: string, patch: QueuePatch, opts: RequestOptions = {}): Promise<Queue> {
    return queueFromWire(await this.request("PATCH", `/v1/queues/${enc(name)}`, queueConfigToWire(patch), { signal: opts.signal }));
  }

  /** Admin role required. */
  async listQueues(params: ListQueuesParams = {}): Promise<Page<Queue>> {
    const w: any = await this.request("GET", `/v1/queues${query({
      name_prefix: params.namePrefix,
      state: params.state,
      task_counts: params.taskCounts ? "true" : undefined,
      page_size: params.pageSize,
      page_token: params.pageToken,
    })}`, undefined, { signal: params.signal });
    return { items: (w.queues ?? []).map(queueFromWire), nextPageToken: w.next_page_token || undefined };
  }

  /** How many queues there are in each run state, optionally under a name prefix. */
  async countQueues(params: CountQueuesParams = {}): Promise<QueueCounts> {
    return queueCountsFromWire(await this.request("GET",
      `/v1/queues:count${query({ name_prefix: params.namePrefix })}`, undefined, { signal: params.signal }));
  }

  /** Admin role required. Deletes the queue and every task in it. */
  async deleteQueue(name: string, opts: RequestOptions = {}): Promise<void> {
    await this.deleteIdempotent(`/v1/queues/${enc(name)}`, opts);
  }

  async pauseQueue(name: string, opts: RequestOptions = {}): Promise<Queue> {
    return queueFromWire(await this.request("POST", `/v1/queues/${enc(name)}:pause`, undefined, { signal: opts.signal }));
  }

  async resumeQueue(name: string, opts: RequestOptions = {}): Promise<Queue> {
    return queueFromWire(await this.request("POST", `/v1/queues/${enc(name)}:resume`, undefined, { signal: opts.signal }));
  }

  /**
   * Deletes every task created up to now (exact watermark; IDs become reusable).
   * Retried only when the request never reached the server.
   */
  async purgeQueue(name: string, opts: RequestOptions = {}): Promise<Queue> {
    return queueFromWire(await this.request("POST", `/v1/queues/${enc(name)}:purge`, undefined,
      { signal: opts.signal, policy: "notSent" }));
  }

  async queueStats(name: string, opts: { idPrefix?: string } & RequestOptions = {}): Promise<QueueStats> {
    return statsFromWire(await this.request("GET",
      `/v1/queues/${enc(name)}/stats${query({ id_prefix: opts.idPrefix })}`, undefined, { signal: opts.signal }));
  }

  // --- tasks ---

  /**
   * Enqueue a task. With retries on and no `taskId`, the client picks a
   * UUIDv7 ID before the first attempt so a retry can't enqueue it twice.
   */
  async createTask(queue: string, task: TaskCreate, opts: CreateTaskOptions = {}): Promise<Task> {
    const wire = taskCreateToWire(task);
    let policy: RetryPolicy = "full";
    if (this.retrying(opts.retry) && !wire.task_id) policy = assignId(wire) ? "full" : "notSent";
    return this.postTask(queue, wire, opts, policy, { maybeApplied: false });
  }

  /** createTask with a wire request, including lost-response recovery. */
  private async postTask(queue: string, wire: Record<string, unknown>, opts: CreateTaskOptions, policy: RetryPolicy,
    tracker: Tracker): Promise<Task> {
    try {
      return taskFromWire(await this.request("POST", `/v1/queues/${enc(queue)}/tasks`, wire,
        { signal: opts.signal, retry: opts.retry, policy, tracker }));
    } catch (err) {
      // A retry hit 409: an earlier attempt created the task but its response was lost.
      if (tracker.maybeApplied && isCode(err, "already_exists") && wire.task_id) {
        const id = wire.task_id as string;
        return this.recover(err, () => this.getTask(queue, id, { signal: opts.signal }), opts.signal);
      }
      throw err;
    }
  }

  /**
   * Enqueue up to 500 tasks; non-atomic, per-item results in order.
   * `opts.createQueue` creates a missing queue, as on createTask.
   */
  async createTasks(queue: string, tasks: TaskCreate[], opts: CreateTasksOptions = {}): Promise<BatchResult[]> {
    if (tasks.some((t) => t.createQueue !== undefined)) {
      throw new Error("pushq: pass createQueue in createTasks' options, not on a task");
    }
    const items = tasks.map(taskCreateToWire);
    let policy: RetryPolicy = "full";
    if (this.retrying(opts.retry)) {
      for (const it of items) if (!it.task_id && !assignId(it)) policy = "notSent";
    }
    return this.postTasks(queue, items, opts, policy, { maybeApplied: false });
  }

  /** createTasks with wire items, including lost-response recovery. */
  private async postTasks(queue: string, items: Record<string, unknown>[], opts: CreateTasksOptions,
    policy: RetryPolicy, tracker: Tracker): Promise<BatchResult[]> {
    const w: any = await this.request("POST", `/v1/queues/${enc(queue)}/tasks:batch`, {
      tasks: items,
      ...(opts.createQueue ? { create_queue: queueConfigToWire(opts.createQueue) } : {}),
    }, { signal: opts.signal, retry: opts.retry, policy, tracker });
    const results: BatchResult[] = (w.results ?? []).map(batchResultFromWire);
    if (!tracker.maybeApplied) return results;

    // The batch was resent: items an earlier attempt created now report
    // already_exists. Fetch them instead. A repeated ID within the batch is a
    // real duplicate, so only its first occurrence counts.
    const firstIndex = new Map<string, number>();
    items.forEach((it, i) => {
      const id = it.task_id as string | undefined;
      if (id && !firstIndex.has(id)) firstIndex.set(id, i);
    });
    await Promise.all(results.map(async (r, slot) => {
      const id = items[r.index]?.task_id as string | undefined;
      if (r.error?.code !== "already_exists" || !id || firstIndex.get(id) !== r.index) return;
      try {
        results[slot] = { index: r.index, task: await this.getTask(queue, id, { signal: opts.signal }) };
      } catch {
        // Leave the already_exists error in place.
      }
    }));
    if (opts.signal?.aborted) throw abortReason(opts.signal);
    return results;
  }

  async getTask(queue: string, id: string, opts: { view?: "basic" | "full" } & RequestOptions = {}): Promise<Task> {
    return taskFromWire(await this.request("GET",
      `/v1/queues/${enc(queue)}/tasks/${enc(id)}${query({ view: opts.view })}`, undefined, { signal: opts.signal }));
  }

  async listTasks(queue: string, params: ListTasksParams = {}): Promise<Page<Task>> {
    const w: any = await this.request("GET", `/v1/queues/${enc(queue)}/tasks${query({
      state: params.state,
      id_prefix: params.idPrefix,
      view: params.view,
      page_size: params.pageSize,
      page_token: params.pageToken,
    })}`, undefined, { signal: params.signal });
    return { items: (w.tasks ?? []).map(taskFromWire), nextPageToken: w.next_page_token || undefined };
  }

  /** Deletes a task; the ID stays reserved for the dedup window. */
  async deleteTask(queue: string, id: string, opts: RequestOptions = {}): Promise<void> {
    await this.deleteIdempotent(`/v1/queues/${enc(queue)}/tasks/${enc(id)}`, opts);
  }

  /**
   * Force immediate dispatch, bypassing rate limits and PAUSED state.
   * Retried only when the request never reached the server.
   */
  async runTask(queue: string, id: string, opts: RequestOptions = {}): Promise<Task> {
    return taskFromWire(await this.request("POST", `/v1/queues/${enc(queue)}/tasks/${enc(id)}:run`, undefined,
      { signal: opts.signal, policy: "notSent" }));
  }

  async listAttempts(queue: string, id: string, opts: RequestOptions = {}): Promise<Attempt[]> {
    const w: any = await this.request("GET", `/v1/queues/${enc(queue)}/tasks/${enc(id)}/attempts`, undefined, { signal: opts.signal });
    return (w.attempts ?? []).map(attemptFromWire);
  }

  // --- fallback store ---

  /**
   * Like {@link createTask}, but when pushq is unreachable or failing (a
   * network error, timeout, 429, 500, 502, 503 or 504 after the client's
   * retries) and a fallback store is configured, saves the task there and
   * resolves `{ status: "deferred" }`; the flusher sends it later. Other
   * errors reject, as on createTask. The task always gets a client-generated
   * ID when it has none, so the later send can't create it twice.
   */
  async enqueue(queue: string, task: TaskCreate, opts: CreateTaskOptions = {}): Promise<EnqueueResult> {
    const wire = taskCreateToWire(task);
    if (!wire.task_id) wire.task_id = uuidv7(undefined, true);
    const tracker: Tracker = { maybeApplied: false };
    const firstAttemptAt = Date.now();
    try {
      const created = await this.postTask(queue, wire, opts, "full", tracker);
      return { status: "created", taskId: created.id, task: created, error: null };
    } catch (err) {
      const fb = this.fallback;
      if (!fb || opts.signal?.aborted || !isDeferrable(err)) throw err;
      const mayHaveApplied = tracker.maybeApplied || couldHaveReached(err);
      let saved;
      try {
        saved = await fb.save(queue, wire, firstAttemptAt, err, mayHaveApplied, tracker.attempts ?? 1);
      } catch (storeErr) {
        fb.error(storeErr);
        throw attachStoreError(err, storeErr);
      }
      fb.deferred(saved.info, err);
      return { status: "deferred", taskId: wire.task_id as string, task: null, error: err };
    }
  }

  /**
   * Like {@link createTasks}, with per-item results. When the whole request
   * fails in a way {@link enqueue} defers, every item is saved as its own
   * record (`deferred`); items pushq answers with an `internal` error are
   * saved too. Other item errors come back as `error` (not saved).
   */
  async enqueueTasks(queue: string, tasks: TaskCreate[], opts: CreateTasksOptions = {}): Promise<EnqueueBatchResult[]> {
    if (tasks.some((t) => t.createQueue !== undefined)) {
      throw new Error("pushq: pass createQueue in enqueueTasks' options, not on a task");
    }
    const items = tasks.map(taskCreateToWire);
    for (const it of items) if (!it.task_id) it.task_id = uuidv7(undefined, true);
    const tracker: Tracker = { maybeApplied: false };
    const firstAttemptAt = Date.now();
    const fb = this.fallback;
    const forStore = (i: number) => opts.createQueue
      ? { ...items[i], create_queue: queueConfigToWire(opts.createQueue) }
      : items[i];

    let results: BatchResult[];
    try {
      results = await this.postTasks(queue, items, opts, "full", tracker);
    } catch (err) {
      if (!fb || opts.signal?.aborted || !isDeferrable(err)) throw err;
      const mayHaveApplied = tracker.maybeApplied || couldHaveReached(err);
      const saved: { key: string; info: FallbackRecordInfo }[] = [];
      try {
        for (let i = 0; i < items.length; i++) {
          saved.push(await fb.save(queue, forStore(i), firstAttemptAt, err, mayHaveApplied, tracker.attempts ?? 1));
        }
      } catch (storeErr) {
        // All or nothing: a rejection means nothing was deferred.
        for (const s of saved) await fb.store.delete(s.key).catch(() => {});
        fb.error(storeErr);
        throw attachStoreError(err, storeErr);
      }
      for (const s of saved) fb.deferred(s.info, err);
      return items.map((it, index) => ({
        index, status: "deferred", taskId: it.task_id as string, task: null, error: err,
      }));
    }

    const out: EnqueueBatchResult[] = [];
    for (const r of results) {
      const taskId = (items[r.index]?.task_id as string | undefined) ?? r.task?.id ?? "";
      if (r.task) {
        out.push({ index: r.index, status: "created", taskId: r.task.id, task: r.task, error: null });
        continue;
      }
      const error = r.error ?? { code: "unknown", detail: "" };
      if (fb && error.code === "internal") {
        const itemErr = new PushqError(500, error.code, error.detail);
        try {
          const s = await fb.save(queue, forStore(r.index), firstAttemptAt, itemErr, true, tracker.attempts ?? 1);
          fb.deferred(s.info, itemErr);
          out.push({ index: r.index, status: "deferred", taskId, task: null, error: itemErr });
          continue;
        } catch (storeErr) {
          fb.error(storeErr);
        }
      }
      out.push({ index: r.index, status: "error", taskId, task: null, error });
    }
    return out;
  }

  /**
   * One pass over the fallback store: sends saved tasks, drops expired or
   * rejected ones. The background flusher does this on its own; call it in
   * short-lived processes (scripts, serverless) before exiting.
   */
  async flush(): Promise<FlushReport> {
    if (!this.fallback) return { delivered: 0, dropped: 0, remaining: 0, errors: 0 };
    return this.fallback.flush();
  }

  /** How many records the fallback store holds (0 without one). */
  async pendingCount(): Promise<number> {
    return this.fallback ? (await this.fallback.store.list()).length : 0;
  }

  /**
   * Stops the background flusher, waiting for a running pass to finish its
   * current record. The client stays usable; `flush()` still works.
   */
  async close(): Promise<void> {
    await this.fallback?.close();
  }

  // --- plumbing ---

  private retrying(perCall: boolean | undefined): boolean {
    return this.retry !== undefined && perCall !== false;
  }

  /** DELETE where a 404 on a retry means an earlier attempt already deleted it. */
  private async deleteIdempotent(path: string, opts: RequestOptions): Promise<void> {
    const tracker = { maybeApplied: false };
    try {
      await this.request("DELETE", path, undefined, { signal: opts.signal, tracker });
    } catch (err) {
      if (tracker.maybeApplied && isCode(err, "not_found")) return;
      throw err;
    }
  }

  /** Fetches what a lost-response attempt created; on failure rethrows `original`. */
  private async recover<T>(original: unknown, get: () => Promise<T>, signal?: AbortSignal): Promise<T> {
    try {
      return await get();
    } catch {
      if (signal?.aborted) throw abortReason(signal);
      throw original;
    }
  }

  private async request(method: string, path: string, body?: unknown, call: CallOptions = {}): Promise<any> {
    const url = this.base + path;
    const text = body === undefined ? undefined : JSON.stringify(body); // buffered for resends
    const retry = call.retry === false ? undefined : this.retry;
    const policy = call.policy ?? "full";
    const start = Date.now();
    for (let n = 0; ; n++) {
      const r = await this.attempt(method, url, text, call.signal);
      if (call.tracker) call.tracker.attempts = n + 1;
      if (r.ok) return r.data;
      if (!retry || !retryable(r, policy)) throw r.error;
      if (call.tracker && !r.notSent && r.status !== 429) call.tracker.maybeApplied = true;
      const cap = Math.min(retry.maxDelayMs, retry.initialDelayMs * 2 ** n);
      const delay = r.retryAfterMs ?? Math.random() * cap;
      if (Date.now() - start + delay > retry.maxElapsedMs) throw r.error;
      await sleep(delay, call.signal);
    }
  }

  /** One HTTP attempt. Throws only on caller abort or a non-network error. */
  private async attempt(method: string, url: string, body: string | undefined, signal?: AbortSignal): Promise<Outcome> {
    if (signal?.aborted) throw abortReason(signal);
    const headers: Record<string, string> = { Accept: "application/json" };
    if (this.apiKey) headers.Authorization = `Bearer ${this.apiKey}`;
    if (body !== undefined) headers["Content-Type"] = "application/json";

    // The per-attempt timeout and the caller's signal, combined by hand
    // (AbortSignal.any needs Node 20.3).
    const ctrl = new AbortController();
    const timer = setTimeout(
      () => ctrl.abort(new DOMException("The operation was aborted due to timeout", "TimeoutError")),
      this.timeoutMs,
    );
    const onAbort = () => ctrl.abort(signal!.reason);
    signal?.addEventListener("abort", onAbort, { once: true });
    const fetchFn = this.fetchFn;
    try {
      let resp: Response;
      let text: string;
      try {
        resp = await fetchFn(url, { method, headers, body, signal: ctrl.signal });
        text = resp.status === 204 ? "" : await resp.text();
      } catch (err) {
        if (signal?.aborted) throw abortReason(signal);
        if (err instanceof TypeError || ctrl.signal.aborted || (err as Error)?.name === "TimeoutError") {
          markTransport(err);
          return { ok: false, error: err, notSent: isNotSent(err) };
        }
        throw err;
      }
      if (resp.status === 204) return { ok: true, data: undefined };
      let parsed: any;
      try {
        parsed = text ? JSON.parse(text) : undefined;
      } catch {
        parsed = undefined;
      }
      if (resp.ok) return { ok: true, data: parsed };
      const error = new PushqError(
        resp.status,
        parsed?.code ?? "internal",
        parsed?.detail ?? parsed?.title ?? text.slice(0, 200) ?? resp.statusText,
      );
      const retryAfterMs = resp.status === 429 || resp.status === 503
        ? parseRetryAfter(resp.headers.get("Retry-After"))
        : undefined;
      return { ok: false, error, status: resp.status, retryAfterMs };
    } finally {
      clearTimeout(timer);
      signal?.removeEventListener("abort", onAbort);
    }
  }
}

function retryable(r: Extract<Outcome, { ok: false }>, policy: RetryPolicy): boolean {
  if (r.status === undefined) return policy === "full" || !!r.notSent; // transport failure
  if (r.status === 429) return true;
  return policy === "full" && RETRYABLE_STATUSES.includes(r.status);
}

/** Attaches a store failure to the pushq error being rethrown (as `cause` when it has none). */
function attachStoreError(err: unknown, storeErr: unknown): unknown {
  if (err && typeof err === "object" && (err as { cause?: unknown }).cause === undefined) {
    try {
      Object.defineProperty(err, "cause", { value: storeErr, configurable: true, writable: true });
    } catch {
      // Frozen error: onError still reported the store failure.
    }
  }
  return err;
}

function parseRetryAfter(v: string | null): number | undefined {
  if (!v) return undefined;
  const s = v.trim();
  if (/^\d+$/.test(s)) return Number(s) * 1000;
  const at = Date.parse(s);
  return Number.isNaN(at) ? undefined : Math.max(0, at - Date.now());
}

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(abortReason(signal));
    const onAbort = () => {
      clearTimeout(t);
      reject(abortReason(signal!));
    };
    const t = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

function abortReason(signal: AbortSignal): unknown {
  return signal.reason ?? new DOMException("This operation was aborted", "AbortError");
}

function isCode(err: unknown, code: string): boolean {
  return err instanceof PushqError && err.code === code;
}

/** Gives a wire task a client-generated ID; false when the runtime can't make one. */
function assignId(wire: Record<string, unknown>): boolean {
  const id = uuidv7();
  if (id) wire.task_id = id;
  return id !== undefined;
}

const enc = encodeURIComponent;

function query(params: Record<string, string | number | undefined>): string {
  const parts: string[] = [];
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== "") parts.push(`${k}=${encodeURIComponent(String(v))}`);
  }
  return parts.length ? `?${parts.join("&")}` : "";
}

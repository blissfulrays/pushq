/** Rate limits for a queue (GCP Cloud Tasks semantics). */
export interface RateLimits {
  /** Tokens per second. Default 500. */
  maxDispatchesPerSecond?: number;
  /**
   * Dispatches per hour, spread evenly across the hour. Use instead of
   * `maxDispatchesPerSecond` and `maxBurstSize`; combining them is rejected.
   * On `patchQueue`, setting it switches the queue to hourly mode; setting
   * `maxDispatchesPerSecond` switches it back.
   */
  maxDispatchesPerHour?: number;
  /** Token bucket burst. 0/omitted = auto: clamp(ceil(rate), 1, 500). */
  maxBurstSize?: number;
  /** Max concurrent in-flight dispatches. Default 1000. */
  maxConcurrentDispatches?: number;
  /**
   * Lowest rate a `Pushq-Rate-Factor` response header can lower an hourly
   * queue to. Default 1. Only with `maxDispatchesPerHour`.
   */
  minDispatchesPerHour?: number;
  /**
   * Lowest rate a `Pushq-Rate-Factor` response header can lower a per-second
   * queue to. Default one per hour (1/3600). Not with `maxDispatchesPerHour`;
   * use `minDispatchesPerHour`.
   */
  minDispatchesPerSecond?: number;
  /**
   * How long an override set by a `Pushq-Rate-Factor` response header lasts;
   * each new factor restarts it. Default 21600 (6 hours), up to 2592000 (30 days).
   */
  overrideDurationSeconds?: number;
}

/**
 * A temporary rate that replaces the queue's base rate until it expires. Set
 * it with `patchQueue(name, { rateLimitOverride: {...} })`, clear it with
 * `rateLimitOverride: null`; leaving it out changes nothing. Give the rate in
 * the queue's unit (`maxDispatchesPerHour` on an hourly queue, otherwise
 * `maxDispatchesPerSecond` and optionally `maxBurstSize`) and either
 * `expiresInSeconds` or `expiresAt` (at most 30 days ahead).
 */
export interface RateLimitOverride {
  maxDispatchesPerSecond?: number;
  maxDispatchesPerHour?: number;
  maxBurstSize?: number;
  /** Seconds from now. Exclusive with expiresAt. */
  expiresInSeconds?: number;
  /** Exclusive with expiresInSeconds. */
  expiresAt?: Date | string;
}

/** The temporary rate in force on a queue (see {@link RateLimitOverride}). */
export interface ActiveRateLimitOverride {
  maxDispatchesPerSecond: number;
  /** Set only on an hourly queue. */
  maxDispatchesPerHour?: number;
  maxBurstSize: number;
  expiresAt: Date;
  /** "api": set with patchQueue. "response": set by a `Pushq-Rate-Factor` response header. */
  source: "api" | "response";
}

/** The rate limits dispatching uses now: the override while active, else the queue's rateLimits. */
export interface EffectiveRateLimits {
  maxDispatchesPerSecond: number;
  /** Set only when the effective rate is hourly. */
  maxDispatchesPerHour?: number;
  maxBurstSize: number;
  maxConcurrentDispatches: number;
}

/** The 429/503 response with Retry-After that set a queue's cooldown. */
export interface Cooldown {
  /** 429 or 503. */
  status: number;
  /** The task whose response set it. */
  taskId: string;
  startedAt: Date;
  /** When it ends or ended (the time of the resumeQueue that ended it early). */
  until: Date;
}

/** Retry configuration (GCP Cloud Tasks semantics). */
export interface RetryConfig {
  /** Includes the first attempt; -1 = unlimited. Default 100. */
  maxAttempts?: number;
  /** Seconds from the first attempt; 0 = unlimited. */
  maxRetryDurationSeconds?: number;
  minBackoffSeconds?: number;
  maxBackoffSeconds?: number;
  /** Interval doubles this many times, then grows linearly, capped at maxBackoff. */
  maxDoublings?: number;
  /**
   * Queue only (ignored on a task's retry override): longest a 429/503 with
   * Retry-After stops the queue, 0–86400. Default 30.
   */
  maxCooldownSeconds?: number;
  /**
   * Queue only: whether a 429/503 with Retry-After counts toward maxAttempts.
   * Default true; `false` is sent as is.
   */
  retryAfterCountsAsAttempt?: boolean;
  /**
   * Queue only: with `retryAfterCountsAsAttempt: false`, how many uncounted
   * Retry-After retries a task may have before it fails, 1–10000. Default 100.
   */
  maxRetryAfterRetries?: number;
}

export interface Target {
  /** Absolute http(s) URL; resolves tasks created with a relative `path`. */
  baseUrl?: string;
  /** Overrides every task's method when set. */
  method?: string;
  /** Merged over task headers at dispatch (queue wins). */
  headers?: Record<string, string>;
  /**
   * Standard Webhooks secret ("whsec_…"). On upsert: undefined = keep the
   * stored secret, "" = clear it.
   */
  signingSecret?: string;
}

export interface QueueConfig {
  rateLimits?: RateLimits;
  retry?: RetryConfig;
  target?: Target;
  deadLetterQueue?: string;
}

export interface QueuePatch extends QueueConfig {
  state?: "running" | "paused" | "disabled";
  /**
   * Set a temporary rate (an object), clear it (`null`), or leave it
   * unchanged (omitted/undefined). Changing `rateLimits` during an override
   * changes only the base rate.
   */
  rateLimitOverride?: RateLimitOverride | null;
}

export interface Queue {
  name: string;
  state: "running" | "paused" | "disabled";
  /**
   * `maxDispatchesPerHour` is set only when the queue uses an hourly rate;
   * `maxDispatchesPerSecond` is then derived from it (per hour / 3600).
   */
  rateLimits: Required<Omit<RateLimits, "maxDispatchesPerHour" | "minDispatchesPerHour">> & {
    maxDispatchesPerHour?: number;
    /** Set only in hourly mode; `minDispatchesPerSecond` is then derived from it. */
    minDispatchesPerHour?: number;
  };
  retry: Required<RetryConfig>;
  /** The temporary rate in force, if any. */
  rateLimitOverride?: ActiveRateLimitOverride;
  /** What dispatching uses now: the override while active, else rateLimits. */
  effectiveRateLimits?: EffectiveRateLimits;
  /**
   * While a 429/503 Retry-After cooldown runs, no new deliveries start before
   * this time. resumeQueue ends it early.
   */
  cooldownUntil?: Date;
  /** The response that set the current or most recent cooldown. */
  lastCooldown?: Cooldown;
  target: {
    baseUrl?: string;
    method?: string;
    headers?: Record<string, string>;
    hasSigningSecret: boolean;
  };
  deadLetterQueue?: string;
  purgedAt?: Date;
  createdAt: Date;
  updatedAt: Date;
  /**
   * Unfinished tasks (pending, scheduled or running). Set only by
   * `listQueues({ taskCounts: true })`.
   */
  taskCount?: number;
}

/** How many queues are in each run state ({@link Pushq.countQueues}). */
export interface QueueCounts {
  total: number;
  running: number;
  paused: number;
  disabled: number;
}

export interface QueueStats {
  state: string;
  pending: number;
  running: number;
  succeeded: number;
  failed: number;
  scheduledFuture: number;
  oldestDueAt?: Date;
  oldestDueAgeSeconds?: number;
  dispatchedLast1m: number;
  errorsLast1m: number;
  dispatchedLast1h: number;
  errorsLast1h: number;
  lastPurge?: Date;
  /** Expired tasks still kept (removed with failed tasks, per retention). */
  expired: number;
  expiredLast1m: number;
  expiredLast1h: number;
}

export interface TaskCreate {
  /** Client-chosen ID for dedup (409 on collision). Omitted = server UUIDv7. */
  taskId?: string;
  /** Absolute http(s) URL. Exactly one of url/path. */
  url?: string;
  /** Path resolved against the queue's target.baseUrl at dispatch time. */
  path?: string;
  method?: string;
  headers?: Record<string, string>;
  /** Raw body bytes or string. Exclusive with jsonBody. POST/PUT/PATCH only. */
  body?: Uint8Array | string;
  /**
   * Request body as JSON, sent with Content-Type: application/json. Any value
   * JSON.stringify accepts: plain objects, class instances (own enumerable
   * fields), objects with toJSON(), values parsed by Zod/Valibot, etc.
   * Exclusive with body.
   */
  jsonBody?: unknown;
  /** Exclusive with delaySeconds. */
  scheduleTime?: Date | string;
  delaySeconds?: number;
  /** 15–1800; default 600. */
  dispatchDeadlineSeconds?: number;
  /** Per-task override of the queue retry config (any subset). */
  retry?: RetryConfig;
  /**
   * If the task hasn't started a delivery by this time it is never delivered:
   * it goes to the dead-letter queue (reason "expired") or ends in state
   * "expired". Must be in the future and after the schedule time. Exclusive
   * with expireAfterSeconds.
   */
  expiresAt?: Date | string;
  /** expiresAt as seconds from task creation. Exclusive with expiresAt. */
  expireAfterSeconds?: number;
  /**
   * Create the queue from this config if it doesn't exist yet. An existing
   * queue is used unchanged: the config is never applied to it. `{}` creates
   * the queue with server defaults. Not allowed on items of createTasks; pass
   * it as createTasks' options instead.
   */
  createQueue?: QueueConfig;
}

/** Per-call options every method accepts. */
export interface RequestOptions {
  /**
   * Cancels the call, including any automatic retries and the wait between
   * them. The call rejects with the signal's reason.
   */
  signal?: AbortSignal;
}

/** Options for {@link Pushq.createTask}. */
export interface CreateTaskOptions extends RequestOptions {
  /** `false` turns off automatic retries for this call only. */
  retry?: boolean;
}

/** Options for {@link Pushq.createTasks}. */
export interface CreateTasksOptions extends RequestOptions {
  /** Create the queue from this config if it doesn't exist, as on createTask. */
  createQueue?: QueueConfig;
  /** `false` turns off automatic retries for this call only. */
  retry?: boolean;
}

export interface Task {
  id: string;
  queue: string;
  state: "pending" | "running" | "succeeded" | "failed" | "expired";
  url: string;
  method: string;
  headers?: Record<string, string>;
  /** Only populated with view: "full". */
  body?: Uint8Array;
  scheduleTime: Date;
  createdAt: Date;
  dispatchDeadlineSeconds: number;
  retry?: RetryConfig;
  dispatchCount: number;
  responseCount: number;
  firstAttemptAt?: Date;
  finishedAt?: Date;
  lastAttempt?: { at: Date; status?: number; error?: string };
  /** Never delivered from this time on (state "expired"). */
  expiresAt?: Date;
  /** Retries after 429/503 Retry-After that didn't count as attempts. */
  retryAfterRetries: number;
}

export interface Attempt {
  number: number;
  dispatchTime: Date;
  responseTime?: Date;
  responseStatus?: number;
  errorKind?: string;
  errorSnippet?: string;
  durationMs: number;
}

export interface BatchResult {
  index: number;
  task?: Task;
  error?: { code: string; detail: string };
}

export interface ListTasksParams extends RequestOptions {
  state?: "pending" | "running" | "succeeded" | "failed" | "expired";
  idPrefix?: string;
  view?: "basic" | "full";
  pageSize?: number;
  pageToken?: string;
}

export interface ListQueuesParams extends RequestOptions {
  namePrefix?: string;
  /** Only queues in this run state. */
  state?: "running" | "paused" | "disabled";
  /** Fill in each queue's `taskCount` (unfinished tasks). */
  taskCounts?: boolean;
  pageSize?: number;
  pageToken?: string;
}

export interface CountQueuesParams extends RequestOptions {
  namePrefix?: string;
}

export interface Page<T> {
  items: T[];
  nextPageToken?: string;
}

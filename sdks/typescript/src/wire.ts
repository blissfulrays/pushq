// Conversion between the snake_case wire format and the camelCase SDK types.
import type {
  ActiveRateLimitOverride, Attempt, BatchResult, Cooldown, EffectiveRateLimits, Queue,
  QueueConfig, QueueCounts, QueuePatch, QueueStats, RateLimitOverride, RetryConfig, Task, TaskCreate,
} from "./types.js";

const toB64 = (data: Uint8Array): string => {
  let bin = "";
  for (const b of data) bin += String.fromCharCode(b);
  return btoa(bin);
};

const fromB64 = (s: string): Uint8Array => {
  const bin = atob(s);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
};

const date = (s: string | undefined | null): Date | undefined => (s ? new Date(s) : undefined);

const iso = (d: Date | string | undefined): string | undefined =>
  d instanceof Date ? d.toISOString() : d;

export function retryToWire(r: RetryConfig | undefined): Record<string, unknown> | undefined {
  if (!r) return undefined;
  return prune({
    max_attempts: r.maxAttempts,
    max_retry_duration_seconds: r.maxRetryDurationSeconds,
    min_backoff_seconds: r.minBackoffSeconds,
    max_backoff_seconds: r.maxBackoffSeconds,
    max_doublings: r.maxDoublings,
    max_cooldown_seconds: r.maxCooldownSeconds,
    retry_after_counts_as_attempt: r.retryAfterCountsAsAttempt,
    max_retry_after_retries: r.maxRetryAfterRetries,
  });
}

function retryFromWire(w: any): RetryConfig | undefined {
  if (!w) return undefined;
  return {
    maxAttempts: w.max_attempts,
    maxRetryDurationSeconds: w.max_retry_duration_seconds,
    minBackoffSeconds: w.min_backoff_seconds,
    maxBackoffSeconds: w.max_backoff_seconds,
    maxDoublings: w.max_doublings,
    maxCooldownSeconds: w.max_cooldown_seconds,
    retryAfterCountsAsAttempt: w.retry_after_counts_as_attempt,
    maxRetryAfterRetries: w.max_retry_after_retries,
  };
}

function overrideToWire(o: RateLimitOverride | null | undefined): Record<string, unknown> | null | undefined {
  if (o === null) return null; // JSON null clears the override
  if (o === undefined) return undefined; // omitted: leave it unchanged
  return prune({
    max_dispatches_per_second: o.maxDispatchesPerSecond,
    max_dispatches_per_hour: o.maxDispatchesPerHour,
    max_burst_size: o.maxBurstSize,
    expires_in_seconds: o.expiresInSeconds,
    expires_at: iso(o.expiresAt),
  }) ?? {};
}

function overrideFromWire(w: any): ActiveRateLimitOverride | undefined {
  if (!w) return undefined;
  return {
    maxDispatchesPerSecond: w.max_dispatches_per_second,
    maxDispatchesPerHour: w.max_dispatches_per_hour ?? undefined,
    maxBurstSize: w.max_burst_size,
    expiresAt: new Date(w.expires_at),
    source: w.source,
  };
}

function effectiveFromWire(w: any): EffectiveRateLimits | undefined {
  if (!w) return undefined;
  return {
    maxDispatchesPerSecond: w.max_dispatches_per_second,
    maxDispatchesPerHour: w.max_dispatches_per_hour ?? undefined,
    maxBurstSize: w.max_burst_size,
    maxConcurrentDispatches: w.max_concurrent_dispatches,
  };
}

function cooldownFromWire(w: any): Cooldown | undefined {
  if (!w) return undefined;
  return {
    status: w.status,
    taskId: w.task_id,
    startedAt: new Date(w.started_at),
    until: new Date(w.until),
  };
}

function prune(obj: Record<string, unknown>): Record<string, unknown> | undefined {
  const out: Record<string, unknown> = {};
  let any = false;
  for (const [k, v] of Object.entries(obj)) {
    if (v !== undefined) {
      out[k] = v;
      any = true;
    }
  }
  return any ? out : undefined;
}

export function queueConfigToWire(cfg: QueueConfig | QueuePatch): Record<string, unknown> {
  const target = cfg.target
    ? prune({
        base_url: cfg.target.baseUrl,
        method: cfg.target.method,
        headers: cfg.target.headers,
        signing_secret: cfg.target.signingSecret,
      })
    : undefined;
  const rateLimits = cfg.rateLimits
    ? prune({
        max_dispatches_per_second: cfg.rateLimits.maxDispatchesPerSecond,
        max_dispatches_per_hour: cfg.rateLimits.maxDispatchesPerHour,
        max_burst_size: cfg.rateLimits.maxBurstSize,
        max_concurrent_dispatches: cfg.rateLimits.maxConcurrentDispatches,
        min_dispatches_per_second: cfg.rateLimits.minDispatchesPerSecond,
        min_dispatches_per_hour: cfg.rateLimits.minDispatchesPerHour,
        override_duration_seconds: cfg.rateLimits.overrideDurationSeconds,
      })
    : undefined;
  // prune drops only undefined, so rate_limit_override: null (clear) is kept.
  return prune({
    state: (cfg as QueuePatch).state,
    rate_limits: rateLimits,
    retry: retryToWire(cfg.retry),
    target,
    dead_letter_queue: cfg.deadLetterQueue,
    rate_limit_override: overrideToWire((cfg as QueuePatch).rateLimitOverride),
  }) ?? {};
}

export function queueFromWire(w: any): Queue {
  return {
    name: w.name,
    state: w.state,
    rateLimits: {
      maxDispatchesPerSecond: w.rate_limits.max_dispatches_per_second,
      maxDispatchesPerHour: w.rate_limits.max_dispatches_per_hour ?? undefined,
      maxBurstSize: w.rate_limits.max_burst_size,
      maxConcurrentDispatches: w.rate_limits.max_concurrent_dispatches,
      minDispatchesPerSecond: w.rate_limits.min_dispatches_per_second,
      minDispatchesPerHour: w.rate_limits.min_dispatches_per_hour ?? undefined,
      overrideDurationSeconds: w.rate_limits.override_duration_seconds,
    },
    retry: retryFromWire(w.retry) as Required<RetryConfig>,
    target: {
      baseUrl: w.target?.base_url,
      method: w.target?.method,
      headers: w.target?.headers,
      hasSigningSecret: !!w.target?.has_signing_secret,
    },
    deadLetterQueue: w.dead_letter_queue,
    purgedAt: date(w.purged_at),
    createdAt: new Date(w.created_at),
    updatedAt: new Date(w.updated_at),
    taskCount: w.task_count ?? undefined,
    rateLimitOverride: overrideFromWire(w.rate_limit_override),
    effectiveRateLimits: effectiveFromWire(w.effective_rate_limits),
    cooldownUntil: date(w.cooldown_until),
    lastCooldown: cooldownFromWire(w.last_cooldown),
  };
}

export function statsFromWire(w: any): QueueStats {
  return {
    state: w.state,
    pending: w.pending,
    running: w.running,
    succeeded: w.succeeded,
    failed: w.failed,
    scheduledFuture: w.scheduled_future,
    oldestDueAt: date(w.oldest_due_at),
    oldestDueAgeSeconds: w.oldest_due_age_seconds,
    dispatchedLast1m: w.dispatched_last_1m,
    errorsLast1m: w.errors_last_1m,
    dispatchedLast1h: w.dispatched_last_1h,
    errorsLast1h: w.errors_last_1h,
    lastPurge: date(w.last_purge),
    expired: w.expired ?? 0,
    expiredLast1m: w.expired_last_1m ?? 0,
    expiredLast1h: w.expired_last_1h ?? 0,
  };
}

export function taskCreateToWire(t: TaskCreate): Record<string, unknown> {
  exclusive(t.body, t.jsonBody, "body or jsonBody");
  exclusive(t.url, t.path, "url or path");
  exclusive(t.scheduleTime, t.delaySeconds, "scheduleTime or delaySeconds");
  exclusive(t.expiresAt, t.expireAfterSeconds, "expiresAt or expireAfterSeconds");
  let bodyBase64: string | undefined;
  if (typeof t.body === "string") {
    bodyBase64 = toB64(new TextEncoder().encode(t.body));
  } else if (t.body instanceof Uint8Array) {
    bodyBase64 = toB64(t.body);
  }
  const schedule = iso(t.scheduleTime);
  return prune({
    task_id: t.taskId,
    url: t.url,
    path: t.path,
    method: t.method,
    headers: t.headers,
    body_base64: bodyBase64,
    json_body: t.jsonBody,
    schedule_time: schedule,
    delay_seconds: t.delaySeconds,
    dispatch_deadline_seconds: t.dispatchDeadlineSeconds,
    retry: retryToWire(t.retry),
    expires_at: iso(t.expiresAt),
    expire_after_seconds: t.expireAfterSeconds,
    create_queue: t.createQueue ? queueConfigToWire(t.createQueue) : undefined,
  }) ?? {};
}

function exclusive(a: unknown, b: unknown, what: string): void {
  if (a !== undefined && b !== undefined) throw new Error(`pushq: provide ${what}, not both`);
}

export function taskFromWire(w: any): Task {
  return {
    id: w.id,
    queue: w.queue,
    state: w.state,
    url: w.url,
    method: w.method,
    headers: w.headers,
    body: w.body_base64 ? fromB64(w.body_base64) : undefined,
    scheduleTime: new Date(w.schedule_time),
    createdAt: new Date(w.created_at),
    dispatchDeadlineSeconds: w.dispatch_deadline_seconds,
    retry: retryFromWire(w.retry),
    dispatchCount: w.dispatch_count,
    responseCount: w.response_count,
    firstAttemptAt: date(w.first_attempt_at),
    finishedAt: date(w.finished_at),
    lastAttempt: w.last_attempt
      ? { at: new Date(w.last_attempt.at), status: w.last_attempt.status, error: w.last_attempt.error }
      : undefined,
    expiresAt: date(w.expires_at),
    retryAfterRetries: w.retry_after_retries ?? 0,
  };
}

export function queueCountsFromWire(w: any): QueueCounts {
  return { total: w.total, running: w.running, paused: w.paused, disabled: w.disabled };
}

export function attemptFromWire(w: any): Attempt {
  return {
    number: w.number,
    dispatchTime: new Date(w.dispatch_time),
    responseTime: date(w.response_time),
    responseStatus: w.response_status,
    errorKind: w.error_kind,
    errorSnippet: w.error_snippet,
    durationMs: w.duration_ms,
  };
}

export function batchResultFromWire(w: any): BatchResult {
  return {
    index: w.index,
    task: w.task ? taskFromWire(w.task) : undefined,
    error: w.error,
  };
}

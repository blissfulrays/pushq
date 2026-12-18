/** Error thrown for any non-2xx API response (RFC 9457 problem+json). */
export class PushqError extends Error {
  readonly status: number;
  /** Stable machine code: already_exists, not_found, failed_precondition, … */
  readonly code: string;
  readonly detail: string;

  constructor(status: number, code: string, detail: string) {
    super(`pushq: ${code} (${status}): ${detail}`);
    this.name = "PushqError";
    this.status = status;
    this.code = code;
    this.detail = detail;
  }

  /** Whether this error has the given machine code, e.g. `err.isCode("not_found")`. */
  isCode(code: string): boolean {
    return this.code === code;
  }
}

/** Statuses retried by the "full" retry policy, and deferred by the fallback store. */
export const RETRYABLE_STATUSES: readonly number[] = [429, 500, 502, 503, 504];

const NOT_SENT_CODES = new Set(["ECONNREFUSED", "ENOTFOUND", "EAI_AGAIN", "EAI_NONAME", "EAI_NODATA"]);

// Errors a request attempt failed with at the transport level (network error
// or per-attempt timeout), as opposed to a caller abort or a programming error.
const transportErrors = new WeakSet<object>();

/** @internal */
export function markTransport(err: unknown): void {
  if (err && typeof err === "object") transportErrors.add(err);
}

/** @internal Whether `err` is a network failure or per-attempt timeout of a request. */
export function isTransport(err: unknown): boolean {
  return !!err && typeof err === "object" && transportErrors.has(err);
}

/** @internal Connection refused or DNS failure: the request never reached the server. */
export function isNotSent(err: unknown, depth = 0): boolean {
  if (!err || typeof err !== "object" || depth > 5) return false;
  const e = err as { code?: unknown; errors?: unknown; cause?: unknown };
  if (typeof e.code === "string" && NOT_SENT_CODES.has(e.code)) return true;
  // Node's happy-eyeballs connect reports an AggregateError, one per address.
  if (Array.isArray(e.errors) && e.errors.length) return e.errors.every((x) => isNotSent(x, depth + 1));
  return isNotSent(e.cause, depth + 1);
}

/** @internal Retryable-class failure: transport error, 429, 500, 502, 503, 504. */
export function isDeferrable(err: unknown): boolean {
  if (err instanceof PushqError) return RETRYABLE_STATUSES.includes(err.status);
  return isTransport(err);
}

/** @internal Whether a failed attempt may have reached pushq (and so may have applied). */
export function couldHaveReached(err: unknown): boolean {
  if (err instanceof PushqError) return err.status !== 429;
  return !isNotSent(err);
}

/** @internal A short description of a failure, never including a request body. */
export function describeError(err: unknown): string {
  if (err instanceof PushqError) return `${err.status} ${err.code}`;
  if (err instanceof Error) {
    let code: unknown;
    for (let e: any = err, i = 0; e && i < 5 && code === undefined; e = e.cause, i++) code = e.code;
    const s = `${err.name}: ${err.message}${typeof code === "string" ? ` (${code})` : ""}`;
    return s.slice(0, 200);
  }
  return String(err).slice(0, 200);
}

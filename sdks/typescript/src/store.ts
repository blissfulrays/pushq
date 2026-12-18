// The byte-oriented store interface behind the fallback store, shared by the
// built-in stores (pushq/directory-store, pushq/s3) and user-provided ones.

/**
 * Where the client keeps tasks it couldn't create while pushq was down.
 * Values are opaque bytes (UTF-8 JSON records); keys are 32 lowercase hex
 * characters. Every method may reject; the client reports store errors
 * through `onError`.
 */
export interface FallbackStore {
  /** Create or replace. Rejects with {@link StoreFullError} when a limit is hit. */
  put(key: string, data: Uint8Array): Promise<void>;
  /** The stored bytes, or null when the key is missing. */
  get(key: string): Promise<Uint8Array | null>;
  /** Every record key. */
  list(): Promise<string[]>;
  /** Removes the record and its lock; a missing key is not an error. */
  delete(key: string): Promise<void>;
  /**
   * Takes the lock on `key` for `leaseMs`. Resolves true when there was no
   * lock or it had expired, false when someone holds it.
   */
  tryClaim(key: string, owner: string, leaseMs: number): Promise<boolean>;
  /** Removes the lock if `owner` still holds it (best effort). */
  release(key: string, owner: string): Promise<void>;
}

/** A store refused a new record because it reached its size or count limit. */
export class StoreFullError extends Error {
  constructor(message = "pushq: fallback store is full") {
    super(message);
    this.name = "StoreFullError";
  }
}

/** Lock object, the same in every SDK: `{"owner": "<16 hex>", "expires_at": "<RFC3339>"}`. */
export interface LockV1 {
  owner: string;
  expires_at: string;
}

/** @internal */
export function encodeLock(owner: string, leaseMs: number, now = Date.now()): Uint8Array {
  const lock: LockV1 = { owner, expires_at: new Date(now + leaseMs).toISOString() };
  return new TextEncoder().encode(JSON.stringify(lock));
}

/** @internal Parses a lock; undefined when it isn't valid lock JSON. */
export function decodeLock(data: Uint8Array | string): LockV1 | undefined {
  try {
    const v = JSON.parse(typeof data === "string" ? data : new TextDecoder().decode(data));
    if (typeof v?.owner !== "string" || typeof v?.expires_at !== "string") return undefined;
    if (Number.isNaN(Date.parse(v.expires_at))) return undefined;
    return v;
  } catch {
    return undefined;
  }
}

/** @internal */
export function lockExpired(lock: LockV1, now = Date.now()): boolean {
  return Date.parse(lock.expires_at) <= now;
}

/** @internal Random lowercase hex of `bytes` bytes (Web Crypto when available). */
export function randomHex(bytes: number): string {
  const b = new Uint8Array(bytes);
  const c = (globalThis as { crypto?: { getRandomValues?: (a: Uint8Array) => Uint8Array } }).crypto;
  if (typeof c?.getRandomValues === "function") c.getRandomValues(b);
  else for (let i = 0; i < bytes; i++) b[i] = Math.floor(Math.random() * 256);
  let hex = "";
  for (const x of b) hex += x.toString(16).padStart(2, "0");
  return hex;
}

/** @internal Keys become file and object names, so only safe characters pass. */
export function checkKey(key: string): void {
  if (!/^[A-Za-z0-9_-]{1,128}$/.test(key)) throw new Error(`pushq: invalid fallback store key ${JSON.stringify(key)}`);
}

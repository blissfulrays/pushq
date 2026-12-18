// UUIDv7 (RFC 9562): 48-bit Unix ms timestamp, version 7, variant 10, the
// rest random. Same format as the IDs the server generates.

/**
 * Returns a lowercase, hyphenated UUIDv7, or undefined when the runtime has
 * no Web Crypto `getRandomValues` (Node 18 without --experimental-global-webcrypto).
 */
export function uuidv7(now?: number): string | undefined;
/** With `weakRandom`, falls back to Math.random instead of returning undefined. */
export function uuidv7(now: number | undefined, weakRandom: true): string;
export function uuidv7(now: number = Date.now(), weakRandom = false): string | undefined {
  const c = (globalThis as { crypto?: { getRandomValues?: (a: Uint8Array) => Uint8Array } }).crypto;
  const b = new Uint8Array(16);
  if (typeof c?.getRandomValues === "function") c.getRandomValues(b);
  else if (weakRandom) for (let i = 0; i < 16; i++) b[i] = Math.floor(Math.random() * 256);
  else return undefined;
  // 48-bit big-endian timestamp. Bit operations are 32-bit, so split it.
  const hi = Math.floor(now / 2 ** 16);
  b[0] = (hi >>> 24) & 0xff;
  b[1] = (hi >>> 16) & 0xff;
  b[2] = (hi >>> 8) & 0xff;
  b[3] = hi & 0xff;
  b[4] = (now >>> 8) & 0xff;
  b[5] = now & 0xff;
  b[6] = (b[6] & 0x0f) | 0x70; // version 7
  b[8] = (b[8] & 0x3f) | 0x80; // variant 10
  let hex = "";
  for (const x of b) hex += x.toString(16).padStart(2, "0");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

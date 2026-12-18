// DirectoryStore on a real temp directory.
import { mkdtempSync, readdirSync, rmSync, statSync, utimesSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { DirectoryStore, StoreFullError } from "../src/directory-store.js";
import { StoreFullError as CoreStoreFullError } from "../src/index.js";

const enc = (s: string) => new TextEncoder().encode(s);
const dec = (b: Uint8Array | null) => (b ? new TextDecoder().decode(b) : null);
const K1 = "0123456789abcdef0123456789abcdef";
const K2 = "fedcba9876543210fedcba9876543210";
const K3 = "00000000000000000000000000000000";
const posix = process.platform !== "win32";

const dirs: string[] = [];
function tmp(): string {
  const d = mkdtempSync(join(tmpdir(), "pushq-ds-"));
  dirs.push(d);
  return d;
}
afterEach(() => {
  for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true });
});

describe("DirectoryStore", () => {
  it("creates the directory 0700 and records 0600", async () => {
    const path = join(tmp(), "a", "b");
    const s = new DirectoryStore(path);
    await s.put(K1, enc("{}"));
    if (posix) {
      expect(statSync(path).mode & 0o777).toBe(0o700);
      expect(statSync(join(path, `${K1}.json`)).mode & 0o777).toBe(0o600);
    }
  });

  it("put, get, list, replace, delete", async () => {
    const s = new DirectoryStore(tmp());
    expect(await s.list()).toEqual([]);
    expect(await s.get(K1)).toBeNull();
    await s.put(K1, enc("one"));
    await s.put(K2, enc("two"));
    expect((await s.list()).sort()).toEqual([K1, K2].sort());
    await s.put(K1, enc("uno"));
    expect(dec(await s.get(K1))).toBe("uno");
    await s.delete(K1);
    await s.delete(K1); // idempotent
    expect(await s.list()).toEqual([K2]);
  });

  it("list on a missing directory is empty", async () => {
    expect(await new DirectoryStore(join(tmp(), "missing")).list()).toEqual([]);
  });

  it("writes atomically: no temp files left, only whole records visible", async () => {
    const path = tmp();
    const s = new DirectoryStore(path);
    const big = "x".repeat(1 << 20);
    await s.put(K1, enc("start" + big));
    const writes = Promise.all(Array.from({ length: 20 }, (_, i) => s.put(K1, enc(i + big))));
    const reads: (string | null)[] = [];
    for (let i = 0; i < 20; i++) reads.push(dec(await s.get(K1)));
    await writes;
    for (const r of reads) expect(r!.endsWith(big)).toBe(true); // never a partial record
    expect(readdirSync(path)).toEqual([`${K1}.json`]);
  });

  it("ignores temp and lock files in list, and removes old temp files", async () => {
    const path = tmp();
    const s = new DirectoryStore(path);
    await s.put(K1, enc("{}"));
    writeFileSync(join(path, `.${K2}.abc.tmp`), "partial");
    writeFileSync(join(path, `.${K3}.old.tmp`), "partial");
    const old = new Date(Date.now() - 2 * 3600_000);
    utimesSync(join(path, `.${K3}.old.tmp`), old, old);
    await s.tryClaim(K1, "me", 60_000);
    expect(await s.list()).toEqual([K1]);
    expect(readdirSync(path).sort()).toEqual([`.${K2}.abc.tmp`, `${K1}.json`, `${K1}.lock`].sort());
  });

  it("limits new records by count and bytes; replacing is always allowed", async () => {
    const s = new DirectoryStore(tmp(), { maxRecords: 2, maxBytes: 10 });
    await s.put(K1, enc("aaaa"));
    await s.put(K2, enc("bbbb"));
    const err = await s.put(K3, enc("c")).catch((e) => e);
    expect(err).toBeInstanceOf(StoreFullError);
    expect(err).toBeInstanceOf(CoreStoreFullError);
    await s.put(K1, enc("aaaaaaaaaaaaaaaaaaaa")); // replace beyond the byte limit is allowed
    await s.delete(K2);
    await expect(s.put(K3, enc("c"))).rejects.toBeInstanceOf(StoreFullError); // bytes now
    const t = new DirectoryStore(tmp(), { maxBytes: 4 });
    await t.put(K1, enc("1234"));
    await expect(t.put(K2, enc("5"))).rejects.toBeInstanceOf(StoreFullError);
  });

  it("locks: claim, held, expired takeover, release only by owner", async () => {
    const path = tmp();
    const s = new DirectoryStore(path);
    await s.put(K1, enc("{}"));
    expect(await s.tryClaim(K1, "aaaa", 60_000)).toBe(true);
    if (posix) expect(statSync(join(path, `${K1}.lock`)).mode & 0o777).toBe(0o600);
    expect(await s.tryClaim(K1, "bbbb", 60_000)).toBe(false);
    expect(await s.tryClaim(K1, "aaaa", 60_000)).toBe(false); // held, even by the same owner
    await s.release(K1, "bbbb"); // not the owner: no-op
    expect(await s.tryClaim(K1, "bbbb", 60_000)).toBe(false);
    await s.release(K1, "aaaa");
    expect(await s.tryClaim(K1, "bbbb", 1)).toBe(true);
    await new Promise((r) => setTimeout(r, 5));
    expect(await s.tryClaim(K1, "cccc", 60_000)).toBe(true); // expired: taken over
    expect(await s.tryClaim(K1, "bbbb", 60_000)).toBe(false);
    await s.delete(K1); // deletes the lock too
    expect(readdirSync(path)).toEqual([]);
    await s.release(K1, "cccc"); // missing lock: fine
  });

  it("an unreadable lock expires a lease after it was written", async () => {
    const path = tmp();
    const s = new DirectoryStore(path);
    writeFileSync(join(path, `${K1}.lock`), "");
    expect(await s.tryClaim(K1, "aaaa", 60_000)).toBe(false);
    const old = new Date(Date.now() - 120_000);
    utimesSync(join(path, `${K1}.lock`), old, old);
    expect(await s.tryClaim(K1, "aaaa", 60_000)).toBe(true);
  });

  it("only one of many concurrent claimers wins", async () => {
    const path = tmp();
    const stores = Array.from({ length: 10 }, () => new DirectoryStore(path));
    const won = await Promise.all(stores.map((s, i) => s.tryClaim(K1, `owner${i}`, 60_000)));
    expect(won.filter(Boolean)).toHaveLength(1);
  });

  it("rejects unsafe keys", async () => {
    const s = new DirectoryStore(tmp());
    await expect(s.put("../evil", enc("x"))).rejects.toThrow(/invalid/);
    await expect(s.get("a/b")).rejects.toThrow(/invalid/);
  });
});

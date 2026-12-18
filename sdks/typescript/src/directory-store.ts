// pushq/directory-store: a fallback store in a local directory (Node, Bun, Deno
// with node:fs). Not for serverless functions, whose disk doesn't outlive them.
import { promises as fs } from "node:fs";
import { join } from "node:path";
import {
  checkKey, decodeLock, encodeLock, lockExpired, randomHex, StoreFullError, type FallbackStore,
} from "./store.js";

export { StoreFullError, type FallbackStore } from "./store.js";

export interface DirectoryStoreOptions {
  /** Most records kept; a new record beyond it rejects with StoreFullError. Default 10_000. */
  maxRecords?: number;
  /** Most bytes kept in records; default 100 MiB. */
  maxBytes?: number;
}

const TEMP_MAX_AGE_MS = 3600_000;
const CLEAN_EVERY_MS = 10 * 60_000;
const isWindows = typeof process !== "undefined" && process.platform === "win32";

/**
 * Keeps each record as `<key>.json` (mode 0600) in a directory it creates
 * with mode 0700. Writes are atomic (temp file, fsync, rename); locks are
 * `<key>.lock` files created exclusively. Several processes on one machine
 * can share a directory.
 */
export class DirectoryStore implements FallbackStore {
  readonly path: string;
  private readonly maxRecords: number;
  private readonly maxBytes: number;
  private ready?: Promise<void>;
  private lastClean = 0;

  constructor(path: string, opts: DirectoryStoreOptions = {}) {
    this.path = path;
    this.maxRecords = opts.maxRecords ?? 10_000;
    this.maxBytes = opts.maxBytes ?? 100 * 1024 * 1024;
  }

  async put(key: string, data: Uint8Array): Promise<void> {
    checkKey(key);
    await this.ensureDir();
    const target = this.file(key, ".json");
    if (!(await exists(target))) {
      const usage = await this.usage();
      if (usage.count + 1 > this.maxRecords || usage.bytes + data.length > this.maxBytes) {
        throw new StoreFullError(
          `pushq: fallback directory ${this.path} is full (${usage.count} records, ${usage.bytes} bytes)`);
      }
    }
    const tmp = join(this.path, `.${key}.${randomHex(6)}.tmp`);
    const fh = await fs.open(tmp, "wx", 0o600);
    try {
      try {
        if (!isWindows) await fh.chmod(0o600);
        await fh.writeFile(data);
        await fh.sync();
      } finally {
        await fh.close();
      }
      await fs.rename(tmp, target);
    } catch (err) {
      await fs.unlink(tmp).catch(() => {});
      throw err;
    }
  }

  async get(key: string): Promise<Uint8Array | null> {
    checkKey(key);
    try {
      return await fs.readFile(this.file(key, ".json"));
    } catch (err) {
      if (isNoEnt(err)) return null;
      throw err;
    }
  }

  async list(): Promise<string[]> {
    let names: string[];
    try {
      names = await fs.readdir(this.path);
    } catch (err) {
      if (isNoEnt(err)) return [];
      throw err;
    }
    if (Date.now() - this.lastClean > CLEAN_EVERY_MS) {
      this.lastClean = Date.now();
      await this.cleanTemp(names);
    }
    return names.filter(isRecordFile).map((n) => n.slice(0, -5));
  }

  async delete(key: string): Promise<void> {
    checkKey(key);
    await unlinkIfExists(this.file(key, ".json"));
    await unlinkIfExists(this.file(key, ".lock"));
  }

  async tryClaim(key: string, owner: string, leaseMs: number): Promise<boolean> {
    checkKey(key);
    await this.ensureDir();
    const lockPath = this.file(key, ".lock");
    if (await createLock(lockPath, owner, leaseMs)) return true;
    let expired: boolean;
    try {
      const [data, st] = await Promise.all([fs.readFile(lockPath), fs.stat(lockPath)]);
      const lock = decodeLock(data);
      // An unreadable lock (a writer died mid-write) expires a lease after it was made.
      expired = lock ? lockExpired(lock) : st.mtimeMs + leaseMs <= Date.now();
    } catch (err) {
      if (!isNoEnt(err)) throw err;
      expired = true; // released meanwhile
    }
    if (!expired) return false;
    await unlinkIfExists(lockPath);
    // Losing this race returns false; task_id dedup protects a double send anyway.
    return createLock(lockPath, owner, leaseMs);
  }

  async release(key: string, owner: string): Promise<void> {
    checkKey(key);
    const lockPath = this.file(key, ".lock");
    try {
      const lock = decodeLock(await fs.readFile(lockPath));
      if (lock?.owner === owner) await unlinkIfExists(lockPath);
    } catch (err) {
      if (!isNoEnt(err)) throw err;
    }
  }

  private file(key: string, ext: string): string {
    return join(this.path, key + ext);
  }

  private ensureDir(): Promise<void> {
    this.ready ??= (async () => {
      const created = await fs.mkdir(this.path, { recursive: true, mode: 0o700 });
      if (created !== undefined && !isWindows) await fs.chmod(this.path, 0o700);
    })().catch((err) => {
      this.ready = undefined;
      throw err;
    });
    return this.ready;
  }

  private async usage(): Promise<{ count: number; bytes: number }> {
    const names = (await fs.readdir(this.path)).filter(isRecordFile);
    let bytes = 0;
    for (let i = 0; i < names.length; i += 64) {
      const sizes = await Promise.all(names.slice(i, i + 64).map((n) =>
        fs.stat(join(this.path, n)).then((s) => s.size, () => 0)));
      for (const s of sizes) bytes += s;
    }
    return { count: names.length, bytes };
  }

  private async cleanTemp(names: string[]): Promise<void> {
    const cutoff = Date.now() - TEMP_MAX_AGE_MS;
    for (const n of names) {
      if (!n.startsWith(".") || !n.endsWith(".tmp")) continue;
      const p = join(this.path, n);
      try {
        if ((await fs.stat(p)).mtimeMs < cutoff) await fs.unlink(p);
      } catch {
        // Gone already, or not ours to remove.
      }
    }
  }
}

function isRecordFile(name: string): boolean {
  return name.endsWith(".json") && !name.startsWith(".");
}

async function createLock(path: string, owner: string, leaseMs: number): Promise<boolean> {
  let fh: fs.FileHandle;
  try {
    fh = await fs.open(path, "wx", 0o600);
  } catch (err) {
    if ((err as NodeJS.ErrnoException)?.code === "EEXIST") return false;
    throw err;
  }
  try {
    await fh.writeFile(encodeLock(owner, leaseMs));
  } finally {
    await fh.close();
  }
  return true;
}

async function exists(path: string): Promise<boolean> {
  try {
    await fs.stat(path);
    return true;
  } catch (err) {
    if (isNoEnt(err)) return false;
    throw err;
  }
}

async function unlinkIfExists(path: string): Promise<void> {
  try {
    await fs.unlink(path);
  } catch (err) {
    if (!isNoEnt(err)) throw err;
  }
}

function isNoEnt(err: unknown): boolean {
  return (err as NodeJS.ErrnoException)?.code === "ENOENT";
}

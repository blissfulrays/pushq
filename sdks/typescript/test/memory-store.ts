// An in-memory FallbackStore for tests, with hooks to make it fail.
import { decodeLock, encodeLock, lockExpired } from "../src/store.js";
import type { FallbackStore } from "../src/index.js";

export class MemoryStore implements FallbackStore {
  readonly records = new Map<string, Uint8Array>();
  readonly locks = new Map<string, Uint8Array>();
  failPut?: Error;
  puts = 0;

  async put(key: string, data: Uint8Array) {
    this.puts++;
    if (this.failPut) throw this.failPut;
    this.records.set(key, data);
  }
  async get(key: string) {
    return this.records.get(key) ?? null;
  }
  async list() {
    return [...this.records.keys()];
  }
  async delete(key: string) {
    this.records.delete(key);
    this.locks.delete(key);
  }
  async tryClaim(key: string, owner: string, leaseMs: number) {
    const cur = this.locks.get(key);
    const lock = cur && decodeLock(cur);
    if (lock && !lockExpired(lock)) return false;
    this.locks.set(key, encodeLock(owner, leaseMs));
    return true;
  }
  async release(key: string, owner: string) {
    const cur = this.locks.get(key);
    if (cur && decodeLock(cur)?.owner === owner) this.locks.delete(key);
  }
  json(key: string): any {
    return JSON.parse(new TextDecoder().decode(this.records.get(key)!));
  }
  setJson(key: string, value: unknown) {
    this.records.set(key, new TextEncoder().encode(JSON.stringify(value)));
  }
}

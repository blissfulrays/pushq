// Fallback record format v1 against the shared fixtures in sdks/testdata/fallback.
import { readFileSync } from "node:fs";
import { createHash } from "node:crypto";
import { describe, expect, it } from "vitest";
import { decodeRecord, encodeRecord, recordKey } from "../src/index.js";
import { absoluteTiming } from "../src/fallback.js";
import { sha256Hex } from "../src/sha256.js";
import { decodeLock, lockExpired } from "../src/store.js";

const dir = new URL("../../testdata/fallback/", import.meta.url);
const fixture = readFileSync(new URL("record-v1.json", dir), "utf8");
const fixtureKey = readFileSync(new URL("record-v1.key", dir), "utf8").trim();

describe("record v1", () => {
  it("derives the fixture's key", () => {
    const rec = decodeRecord(fixture);
    expect(recordKey(rec.base_url, rec.queue, rec.task_id)).toBe(fixtureKey);
  });

  it("parses the fixture and re-serializes to an equivalent object", () => {
    const rec = decodeRecord(new TextEncoder().encode(fixture));
    expect(rec.v).toBe(1);
    expect(rec.queue).toBe("emails/welcome");
    expect(rec.may_have_applied).toBe(true);
    expect(rec.attempts).toBe(4);
    const again = JSON.parse(new TextDecoder().decode(encodeRecord(rec)));
    expect(again).toEqual(JSON.parse(fixture));
  });

  it("ignores unknown top-level fields and keeps them", () => {
    const rec = decodeRecord(JSON.stringify({ ...JSON.parse(fixture), future: { x: 1 } }));
    expect(JSON.parse(new TextDecoder().decode(encodeRecord(rec))).future).toEqual({ x: 1 });
  });

  it.each([2, 0, "1", undefined])("rejects v=%j", (v) => {
    expect(() => decodeRecord(JSON.stringify({ ...JSON.parse(fixture), v }))).toThrow(/version/);
  });

  it("rejects invalid JSON and missing fields", () => {
    expect(() => decodeRecord("{")).toThrow();
    const { request: _, ...noRequest } = JSON.parse(fixture);
    expect(() => decodeRecord(JSON.stringify(noRequest))).toThrow(/request/);
  });

  it("converts relative timing to absolute from the first attempt", () => {
    const first = Date.UTC(2026, 11, 18, 12, 0, 0, 250);
    const req = { task_id: "t", path: "/x", delay_seconds: 90, expire_after_seconds: 3600 };
    const out = absoluteTiming(req, first);
    expect(out).toEqual({
      task_id: "t", path: "/x",
      schedule_time: "2026-12-18T12:01:30.250Z",
      expires_at: "2026-12-18T13:00:00.250Z",
    });
    expect(req.delay_seconds).toBe(90); // input untouched
    expect(absoluteTiming({ schedule_time: "2026-12-18T15:00:00Z" }, first))
      .toEqual({ schedule_time: "2026-12-18T15:00:00Z" });
  });

  it("parses the fixture lock", () => {
    const lock = decodeLock(readFileSync(new URL("lock-v1.json", dir), "utf8"))!;
    expect(lock.owner).toBe("3f6c2a9e8b7d4c1a");
    expect(lockExpired(lock, Date.parse("2026-12-18T14:00:59Z"))).toBe(false);
    expect(lockExpired(lock, Date.parse("2026-12-18T14:01:00Z"))).toBe(true);
  });
});

describe("sha256", () => {
  it.each(["", "abc", "a".repeat(55), "b".repeat(56), "c".repeat(64), "naïve ☃ 🎉", "x".repeat(1000)])(
    "matches node:crypto for %j", (s) => {
      expect(sha256Hex(s)).toBe(createHash("sha256").update(s, "utf8").digest("hex"));
    });
});

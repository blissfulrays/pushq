// S3Store against an S3 emulator (moto), gated on PUSHQ_S3_ENDPOINT; plus
// error handling with a stub client.
import { ListObjectsV2Command, type S3Client } from "@aws-sdk/client-s3";
import { beforeAll, describe, expect, it } from "vitest";
import { StoreFullError as CoreStoreFullError } from "../src/index.js";
import { S3Store, StoreFullError } from "../src/s3.js";
import { newBucket, S3_ENDPOINT, s3Client } from "./s3-helpers.js";

const enc = (s: string) => new TextEncoder().encode(s);
const dec = (b: Uint8Array | null) => (b ? new TextDecoder().decode(b) : null);
const K1 = "0123456789abcdef0123456789abcdef";
const K2 = "fedcba9876543210fedcba9876543210";
const K3 = "00000000000000000000000000000000";

describe.skipIf(!S3_ENDPOINT)("S3Store (moto)", () => {
  const client = S3_ENDPOINT ? s3Client() : (undefined as unknown as S3Client);
  let bucket: string;
  beforeAll(async () => {
    bucket = await newBucket(client, "pushq-ts-store");
  });
  const store = (prefix: string, extra = {}) => new S3Store({ bucket, client, prefix, ...extra });

  it("put, get, list, replace, delete in the documented layout", async () => {
    const s = store("app1");
    expect(s.prefix).toBe("app1/");
    expect(await s.list()).toEqual([]);
    expect(await s.get(K1)).toBeNull();
    await s.put(K1, enc("one"));
    await s.put(K2, enc("two"));
    expect((await s.list()).sort()).toEqual([K1, K2].sort());
    await s.put(K1, enc("uno"));
    expect(dec(await s.get(K1))).toBe("uno");
    expect(await s.tryClaim(K1, "aaaa", 60_000)).toBe(true);
    const objs = await client.send(new ListObjectsV2Command({ Bucket: bucket, Prefix: "app1/" }));
    expect(objs.Contents!.map((o) => o.Key).sort()).toEqual([
      `app1/locks/${K1}.lock`, `app1/pending/${K1}.json`, `app1/pending/${K2}.json`,
    ]);
    expect(await s.list()).toHaveLength(2); // locks aren't records
    await s.delete(K1);
    await s.delete(K1);
    expect(await s.list()).toEqual([K2]);
    const after = await client.send(new ListObjectsV2Command({ Bucket: bucket, Prefix: "app1/locks/" }));
    expect(after.Contents ?? []).toEqual([]); // delete removed the lock too
  });

  it("locks: claim, held, expired takeover, release only by owner", async () => {
    const s = store("locks-test/");
    expect(await s.tryClaim(K1, "aaaa", 60_000)).toBe(true);
    expect(await s.tryClaim(K1, "bbbb", 60_000)).toBe(false);
    await s.release(K1, "bbbb");
    expect(await s.tryClaim(K1, "bbbb", 60_000)).toBe(false);
    await s.release(K1, "aaaa");
    expect(await s.tryClaim(K1, "bbbb", 1)).toBe(true);
    await new Promise((r) => setTimeout(r, 10));
    expect(await s.tryClaim(K1, "cccc", 60_000)).toBe(true);
    expect(await s.tryClaim(K1, "bbbb", 60_000)).toBe(false);
    await s.release(K2, "cccc"); // missing lock: fine
  });

  it("only one of many concurrent claimers wins", async () => {
    const s = store("race");
    const won = await Promise.all(Array.from({ length: 8 }, (_, i) => s.tryClaim(K2, `owner${i}`, 60_000)));
    expect(won.filter(Boolean)).toHaveLength(1);
  });

  it("maxRecords rejects new records with StoreFullError; replacing is allowed", async () => {
    const s = store("full", { maxRecords: 2 });
    await s.put(K1, enc("a"));
    await s.put(K2, enc("b"));
    const err = await s.put(K3, enc("c")).catch((e) => e);
    expect(err).toBeInstanceOf(StoreFullError);
    expect(err).toBeInstanceOf(CoreStoreFullError);
    await s.put(K1, enc("aa"));
  });

  it("sends SSE settings", async () => {
    const s = store("sse", { sse: "AES256" });
    await s.put(K1, enc("{}"));
    expect(dec(await s.get(K1))).toBe("{}");
  });
});

describe("S3Store with a stub client", () => {
  const err = (status: number, name: string) =>
    Object.assign(new Error(name), { name, $metadata: { httpStatusCode: status } });
  function stub(handler: (cmd: any) => unknown) {
    const sent: any[] = [];
    const client = {
      send: async (cmd: any) => {
        sent.push(cmd);
        const r = handler(cmd);
        if (r instanceof Error) throw r;
        return r;
      },
    } as unknown as S3Client;
    return { sent, store: new S3Store({ bucket: "b", client }) };
  }

  it("defaults the prefix to pushq/", () => {
    expect(stub(() => ({})).store.prefix).toBe("pushq/");
  });

  it("paginates list", async () => {
    const { store, sent } = stub((cmd) => cmd.input.ContinuationToken
      ? { Contents: [{ Key: `pushq/pending/${K2}.json` }], IsTruncated: false }
      : { Contents: [{ Key: `pushq/pending/${K1}.json` }, { Key: "pushq/pending/x/y.json" }], IsTruncated: true, NextContinuationToken: "t" });
    expect(await store.list()).toEqual([K1, K2]);
    expect(sent).toHaveLength(2);
  });

  it("claims with a plain put when conditional writes aren't supported", async () => {
    const { store, sent } = stub((cmd) => (cmd.input.IfNoneMatch ? err(501, "NotImplemented") : {}));
    expect(await store.tryClaim(K1, "aaaa", 60_000)).toBe(true);
    expect(sent.map((c) => c.input.IfNoneMatch)).toEqual(["*", undefined]);
  });

  it("a lost takeover race returns false", async () => {
    const expired = JSON.stringify({ owner: "old", expires_at: "2020-01-01T00:00:00Z" });
    const { store } = stub((cmd) => {
      if (cmd.input.IfNoneMatch) return err(412, "PreconditionFailed");
      if (cmd.input.IfMatch) return err(412, "PreconditionFailed");
      return { ETag: '"e1"', Body: { transformToByteArray: async () => enc(expired) } };
    });
    expect(await store.tryClaim(K1, "aaaa", 60_000)).toBe(false);
  });

  it("get maps NoSuchKey to null and rethrows other errors", async () => {
    expect(await stub(() => err(404, "NoSuchKey")).store.get(K1)).toBeNull();
    await expect(stub(() => err(403, "AccessDenied")).store.get(K1)).rejects.toThrow("AccessDenied");
  });
});

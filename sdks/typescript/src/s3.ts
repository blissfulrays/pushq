// pushq/s3: a fallback store in an S3 bucket (or an S3-compatible service).
// Needs the optional peer dependency @aws-sdk/client-s3.
import {
  DeleteObjectCommand, GetObjectCommand, ListObjectsV2Command, PutObjectCommand, S3Client,
  type PutObjectCommandInput,
} from "@aws-sdk/client-s3";
import {
  checkKey, decodeLock, encodeLock, lockExpired, StoreFullError, type FallbackStore,
} from "./store.js";

export { StoreFullError, type FallbackStore } from "./store.js";

export interface S3StoreOptions {
  bucket: string;
  /** Key prefix; "/" is appended when missing. Default "pushq/". */
  prefix?: string;
  /** Your S3 client. Default: `new S3Client({})` (standard credential and region chain). */
  client?: S3Client;
  /** Server-side encryption of records and locks. Default: the bucket's setting. */
  sse?: "AES256" | "aws:kms";
  /** KMS key for `sse: "aws:kms"`. */
  kmsKeyId?: string;
  /** Most records kept (checked with a listing on each new record). Default unlimited. */
  maxRecords?: number;
}

/**
 * Keeps records at `<prefix>pending/<key>.json` and locks at
 * `<prefix>locks/<key>.lock`. Locks use conditional writes (If-None-Match /
 * If-Match). On a backend without them (501, or 400 InvalidArgument) a claim
 * always succeeds; task_id dedup still keeps a task from being created twice.
 */
export class S3Store implements FallbackStore {
  readonly bucket: string;
  readonly prefix: string;
  private readonly client: S3Client;
  private readonly sse?: "AES256" | "aws:kms";
  private readonly kmsKeyId?: string;
  private readonly maxRecords?: number;

  constructor(opts: S3StoreOptions) {
    if (!opts?.bucket) throw new Error("pushq: S3Store needs a bucket");
    this.bucket = opts.bucket;
    const prefix = opts.prefix ?? "pushq/";
    this.prefix = prefix === "" || prefix.endsWith("/") ? prefix : `${prefix}/`;
    this.client = opts.client ?? new S3Client({});
    this.sse = opts.sse;
    this.kmsKeyId = opts.kmsKeyId;
    this.maxRecords = opts.maxRecords;
  }

  async put(key: string, data: Uint8Array): Promise<void> {
    checkKey(key);
    if (this.maxRecords !== undefined) {
      const keys = await this.list();
      if (!keys.includes(key) && keys.length + 1 > this.maxRecords) {
        throw new StoreFullError(`pushq: S3 fallback store is full (${keys.length} records)`);
      }
    }
    await this.putObject({ Key: this.recordKey(key), Body: data });
  }

  async get(key: string): Promise<Uint8Array | null> {
    checkKey(key);
    try {
      const r = await this.client.send(new GetObjectCommand({ Bucket: this.bucket, Key: this.recordKey(key) }));
      return r.Body ? await r.Body.transformToByteArray() : new Uint8Array();
    } catch (err) {
      if (isNotFound(err)) return null;
      throw err;
    }
  }

  async list(): Promise<string[]> {
    const pending = `${this.prefix}pending/`;
    const keys: string[] = [];
    let token: string | undefined;
    do {
      const r = await this.client.send(new ListObjectsV2Command({
        Bucket: this.bucket, Prefix: pending, ContinuationToken: token,
      }));
      for (const o of r.Contents ?? []) {
        const k = o.Key;
        if (k && k.endsWith(".json") && !k.slice(pending.length).includes("/")) {
          keys.push(k.slice(pending.length, -5));
        }
      }
      token = r.IsTruncated ? r.NextContinuationToken : undefined;
    } while (token);
    return keys;
  }

  async delete(key: string): Promise<void> {
    checkKey(key);
    for (const k of [this.recordKey(key), this.lockKey(key)]) {
      try {
        await this.client.send(new DeleteObjectCommand({ Bucket: this.bucket, Key: k }));
      } catch (err) {
        if (!isNotFound(err)) throw err;
      }
    }
  }

  async tryClaim(key: string, owner: string, leaseMs: number): Promise<boolean> {
    checkKey(key);
    const Key = this.lockKey(key);
    const body = () => encodeLock(owner, leaseMs);
    try {
      await this.putObject({ Key, Body: body(), IfNoneMatch: "*" });
      return true;
    } catch (err) {
      if (isUnsupported(err)) {
        await this.putObject({ Key, Body: body() });
        return true;
      }
      if (!isConflict(err)) throw err;
    }

    let etag: string | undefined;
    let expired: boolean;
    try {
      const r = await this.client.send(new GetObjectCommand({ Bucket: this.bucket, Key }));
      etag = r.ETag;
      const lock = r.Body ? decodeLock(await r.Body.transformToByteArray()) : undefined;
      expired = lock
        ? lockExpired(lock)
        : (r.LastModified?.getTime() ?? 0) + leaseMs <= Date.now();
    } catch (err) {
      if (!isNotFound(err)) throw err;
      // Released meanwhile: one more create-new.
      try {
        await this.putObject({ Key, Body: body(), IfNoneMatch: "*" });
        return true;
      } catch (err2) {
        if (isConflict(err2)) return false;
        throw err2;
      }
    }
    if (!expired || !etag) return false;
    try {
      await this.putObject({ Key, Body: body(), IfMatch: etag });
      return true;
    } catch (err) {
      if (isConflict(err) || isNotFound(err)) return false;
      throw err;
    }
  }

  async release(key: string, owner: string): Promise<void> {
    checkKey(key);
    const Key = this.lockKey(key);
    try {
      const r = await this.client.send(new GetObjectCommand({ Bucket: this.bucket, Key }));
      const lock = r.Body ? decodeLock(await r.Body.transformToByteArray()) : undefined;
      if (lock?.owner !== owner) return;
      await this.client.send(new DeleteObjectCommand({ Bucket: this.bucket, Key }));
    } catch (err) {
      if (!isNotFound(err)) throw err;
    }
  }

  private recordKey(key: string): string {
    return `${this.prefix}pending/${key}.json`;
  }

  private lockKey(key: string): string {
    return `${this.prefix}locks/${key}.lock`;
  }

  private async putObject(input: Omit<PutObjectCommandInput, "Bucket">): Promise<void> {
    await this.client.send(new PutObjectCommand({
      Bucket: this.bucket,
      ContentType: "application/json",
      ...(this.sse ? { ServerSideEncryption: this.sse } : {}),
      ...(this.kmsKeyId ? { SSEKMSKeyId: this.kmsKeyId } : {}),
      ...input,
    }));
  }
}

interface AwsError {
  name?: string;
  Code?: string;
  $metadata?: { httpStatusCode?: number };
}

const status = (err: unknown) => (err as AwsError)?.$metadata?.httpStatusCode;
const code = (err: unknown) => (err as AwsError)?.Code ?? (err as AwsError)?.name;

function isNotFound(err: unknown): boolean {
  return status(err) === 404 || code(err) === "NoSuchKey" || code(err) === "NotFound";
}

/** 412 PreconditionFailed, or 409 ConditionalRequestConflict (a concurrent conditional write). */
function isConflict(err: unknown): boolean {
  return status(err) === 412 || status(err) === 409
    || code(err) === "PreconditionFailed" || code(err) === "ConditionalRequestConflict";
}

/** The backend doesn't support conditional writes. */
function isUnsupported(err: unknown): boolean {
  return status(err) === 501 || code(err) === "NotImplemented"
    || (status(err) === 400 && code(err) === "InvalidArgument");
}

import { CreateBucketCommand, S3Client } from "@aws-sdk/client-s3";

export const S3_ENDPOINT = process.env.PUSHQ_S3_ENDPOINT;

/** A client for the S3 emulator at PUSHQ_S3_ENDPOINT (moto in CI). */
export function s3Client(): S3Client {
  return new S3Client({
    endpoint: S3_ENDPOINT,
    region: "us-east-1",
    forcePathStyle: true,
    credentials: { accessKeyId: "test", secretAccessKey: "test" },
  });
}

export async function newBucket(client: S3Client, prefix: string): Promise<string> {
  const bucket = `${prefix}-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
  await client.send(new CreateBucketCommand({ Bucket: bucket }));
  return bucket;
}

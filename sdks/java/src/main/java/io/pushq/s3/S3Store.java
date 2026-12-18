package io.pushq.s3;

import io.pushq.FallbackLock;
import io.pushq.FallbackStore;
import io.pushq.StoreFullException;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;

/**
 * A {@link FallbackStore} in an S3 bucket (or an S3-compatible service).
 * Needs {@code software.amazon.awssdk:s3} (2.29.20 or later) on the
 * classpath; the pushq artifact declares it optional, so add it yourself:
 *
 * <pre>{@code
 * <dependency>
 *   <groupId>software.amazon.awssdk</groupId>
 *   <artifactId>s3</artifactId>
 *   <version>2.58.0</version>
 * </dependency>
 * }</pre>
 *
 * <pre>{@code
 * S3Store store = S3Store.builder()
 *     .bucket("my-bucket")
 *     .prefix("pushq/")          // default
 *     .client(myS3Client)        // default: S3Client.create(), the standard AWS chain
 *     .sse("AES256")             // or "aws:kms" with kmsKeyId(...)
 *     .build();
 * }</pre>
 *
 * <p>Records are kept at {@code <prefix>pending/<key>.json} and locks at
 * {@code <prefix>locks/<key>.lock}. Locks use S3 conditional writes
 * ({@code If-None-Match: *} to create, {@code If-Match: <etag>} to take over
 * an expired one). On a service without conditional writes (it answers 501
 * or 400 InvalidArgument) the lock is written unconditionally and the claim
 * succeeds; correctness then rests on pushq's task-ID deduplication, which
 * turns a second send of the same record into a no-op.
 *
 * <p>Required IAM permissions: {@code s3:PutObject}, {@code s3:GetObject},
 * {@code s3:DeleteObject} on {@code arn:aws:s3:::<bucket>/<prefix>*}, and
 * {@code s3:ListBucket} on the bucket with an {@code s3:prefix} condition of
 * {@code <prefix>*}.
 */
public final class S3Store implements FallbackStore {

    private final S3Client s3;
    private final String bucket;
    private final String prefix;
    private final ServerSideEncryption sse;
    private final String kmsKeyId;
    private final int maxRecords;

    private S3Store(Builder b) {
        this.bucket = Objects.requireNonNull(b.bucket, "bucket is required");
        if (bucket.isEmpty()) {
            throw new IllegalArgumentException("bucket is required");
        }
        String p = b.prefix == null ? "" : b.prefix;
        this.prefix = p.isEmpty() || p.endsWith("/") ? p : p + "/";
        this.s3 = b.client != null ? b.client : S3Client.create();
        if (b.sse == null || b.sse.isEmpty()) {
            if (b.kmsKeyId != null) {
                throw new IllegalArgumentException("kmsKeyId needs sse(\"aws:kms\")");
            }
            this.sse = null;
        } else {
            ServerSideEncryption s = ServerSideEncryption.fromValue(b.sse);
            if (s == ServerSideEncryption.UNKNOWN_TO_SDK_VERSION) {
                throw new IllegalArgumentException("unsupported sse: " + b.sse + " (use AES256 or aws:kms)");
            }
            if (b.kmsKeyId != null && s != ServerSideEncryption.AWS_KMS) {
                throw new IllegalArgumentException("kmsKeyId needs sse(\"aws:kms\")");
            }
            this.sse = s;
        }
        this.kmsKeyId = b.kmsKeyId;
        this.maxRecords = b.maxRecords;
    }

    /** A store in {@code bucket} under the default prefix {@code pushq/}, using {@code client}. */
    public S3Store(S3Client client, String bucket) {
        this(builder().client(client).bucket(bucket));
    }

    public static Builder builder() {
        return new Builder();
    }

    /** The bucket records are kept in. */
    public String getBucket() {
        return bucket;
    }

    /** The key prefix, ending in {@code /} (or empty). */
    public String getPrefix() {
        return prefix;
    }

    @Override
    public void put(String key, byte[] data) throws IOException {
        Objects.requireNonNull(data, "data");
        try {
            if (maxRecords > 0) {
                List<String> keys = list();
                if (!keys.contains(key) && keys.size() >= maxRecords) {
                    throw new StoreFullException("pushq: S3 fallback store s3://" + bucket + "/" + prefix
                            + " holds the maximum of " + maxRecords + " records");
                }
            }
            s3.putObject(putRequest(recordKey(key)).build(), RequestBody.fromBytes(data));
        } catch (SdkException e) {
            throw wrap("put", e);
        }
    }

    @Override
    public byte[] get(String key) throws IOException {
        try {
            ResponseBytes<GetObjectResponse> obj = getObject(recordKey(key));
            return obj == null ? null : obj.asByteArray();
        } catch (SdkException e) {
            throw wrap("get", e);
        }
    }

    @Override
    public List<String> list() throws IOException {
        String pending = prefix + "pending/";
        List<String> keys = new ArrayList<>();
        try {
            for (S3Object o : s3.listObjectsV2Paginator(ListObjectsV2Request.builder()
                    .bucket(bucket).prefix(pending).build()).contents()) {
                String k = o.key();
                if (k.startsWith(pending) && k.endsWith(".json")) {
                    String key = k.substring(pending.length(), k.length() - ".json".length());
                    if (!key.isEmpty() && key.indexOf('/') < 0) {
                        keys.add(key);
                    }
                }
            }
        } catch (SdkException e) {
            throw wrap("list", e);
        }
        return keys;
    }

    @Override
    public void delete(String key) throws IOException {
        try {
            deleteObject(recordKey(key));
            deleteObject(lockKey(key));
        } catch (SdkException e) {
            throw wrap("delete", e);
        }
    }

    @Override
    public boolean tryClaim(String key, String owner, Duration lease) throws IOException {
        String lockKey = lockKey(key);
        byte[] lock = FallbackLock.create(owner, lease).toJson();
        try {
            try {
                s3.putObject(putRequest(lockKey).ifNoneMatch("*").build(), RequestBody.fromBytes(lock));
                return true;
            } catch (S3Exception e) {
                if (conditionalWritesUnsupported(e)) {
                    s3.putObject(putRequest(lockKey).build(), RequestBody.fromBytes(lock));
                    return true;
                }
                if (!isConditionFailure(e)) {
                    throw e;
                }
            }
            ResponseBytes<GetObjectResponse> existing = getObject(lockKey);
            if (existing == null) {
                // Released in the meantime: try to create it once more.
                try {
                    s3.putObject(putRequest(lockKey).ifNoneMatch("*").build(), RequestBody.fromBytes(lock));
                    return true;
                } catch (S3Exception e) {
                    if (isConditionFailure(e)) {
                        return false;
                    }
                    throw e;
                }
            }
            boolean takeover;
            try {
                takeover = FallbackLock.parse(existing.asByteArray()).isExpired();
            } catch (IOException unreadable) {
                // Not a lock object: expires one lease after it was written.
                Instant written = existing.response().lastModified();
                takeover = written == null || written.plus(lease).isBefore(Instant.now());
            }
            if (!takeover) {
                return false;
            }
            try {
                s3.putObject(putRequest(lockKey).ifMatch(existing.response().eTag()).build(),
                        RequestBody.fromBytes(lock));
                return true;
            } catch (S3Exception e) {
                if (isConditionFailure(e)) {
                    return false; // someone else took it over first
                }
                if (conditionalWritesUnsupported(e)) {
                    s3.putObject(putRequest(lockKey).build(), RequestBody.fromBytes(lock));
                    return true;
                }
                throw e;
            }
        } catch (SdkException e) {
            throw wrap("claim", e);
        }
    }

    @Override
    public void release(String key, String owner) throws IOException {
        String lockKey = lockKey(key);
        try {
            ResponseBytes<GetObjectResponse> existing = getObject(lockKey);
            if (existing == null) {
                return;
            }
            FallbackLock held;
            try {
                held = FallbackLock.parse(existing.asByteArray());
            } catch (IOException unreadable) {
                return;
            }
            if (held.getOwner().equals(owner)) {
                deleteObject(lockKey);
            }
        } catch (SdkException e) {
            throw wrap("release", e);
        }
    }

    // ------------------------------------------------------------------ helpers

    private String recordKey(String key) {
        return prefix + "pending/" + checkKey(key) + ".json";
    }

    private String lockKey(String key) {
        return prefix + "locks/" + checkKey(key) + ".lock";
    }

    private static String checkKey(String key) {
        if (key == null || key.isEmpty() || key.indexOf('/') >= 0) {
            throw new IllegalArgumentException("pushq: invalid store key: " + key);
        }
        return key;
    }

    private PutObjectRequest.Builder putRequest(String objectKey) {
        PutObjectRequest.Builder b = PutObjectRequest.builder()
                .bucket(bucket)
                .key(objectKey)
                .contentType("application/json");
        if (sse != null) {
            b.serverSideEncryption(sse);
            if (kmsKeyId != null) {
                b.ssekmsKeyId(kmsKeyId);
            }
        }
        return b;
    }

    /** Deletes an object; a missing one is fine. */
    private void deleteObject(String objectKey) {
        try {
            s3.deleteObject(DeleteObjectRequest.builder().bucket(bucket).key(objectKey).build());
        } catch (S3Exception e) {
            if (e.statusCode() != 404) {
                throw e;
            }
        }
    }

    /** The object, or null if it does not exist. */
    private ResponseBytes<GetObjectResponse> getObject(String objectKey) {
        try {
            return s3.getObjectAsBytes(GetObjectRequest.builder().bucket(bucket).key(objectKey).build());
        } catch (NoSuchKeyException e) {
            return null;
        } catch (S3Exception e) {
            if (e.statusCode() == 404) {
                return null;
            }
            throw e;
        }
    }

    /** 412 Precondition Failed, or 409 when S3 sees a concurrent conditional write. */
    private static boolean isConditionFailure(S3Exception e) {
        return e.statusCode() == 412 || (e.statusCode() == 409 && "ConditionalRequestConflict".equals(code(e)));
    }

    private static boolean conditionalWritesUnsupported(S3Exception e) {
        String code = code(e);
        return e.statusCode() == 501 || "NotImplemented".equals(code)
                || (e.statusCode() == 400 && "InvalidArgument".equals(code));
    }

    private static String code(S3Exception e) {
        AwsErrorDetails d = e.awsErrorDetails();
        return d == null ? null : d.errorCode();
    }

    private IOException wrap(String op, SdkException e) {
        return new IOException("pushq: S3 fallback store " + op + " failed (s3://" + bucket + "/" + prefix + "): "
                + e.getMessage(), e);
    }

    /** Builder for {@link S3Store}. */
    public static final class Builder {
        private S3Client client;
        private String bucket;
        private String prefix = "pushq/";
        private String sse;
        private String kmsKeyId;
        private int maxRecords;

        private Builder() {
        }

        /** The S3 client to use. Default: {@code S3Client.create()} (standard AWS credential and region chain). */
        public Builder client(S3Client client) {
            this.client = client;
            return this;
        }

        /** The bucket (required). */
        public Builder bucket(String bucket) {
            this.bucket = bucket;
            return this;
        }

        /** Key prefix (default {@code pushq/}); a missing trailing {@code /} is added. */
        public Builder prefix(String prefix) {
            this.prefix = prefix;
            return this;
        }

        /** Server-side encryption for records and locks: {@code "AES256"} or {@code "aws:kms"} (default none). */
        public Builder sse(String sse) {
            this.sse = sse;
            return this;
        }

        /** KMS key for {@code sse("aws:kms")} (default: the bucket's AWS-managed key). */
        public Builder kmsKeyId(String kmsKeyId) {
            this.kmsKeyId = kmsKeyId;
            return this;
        }

        /**
         * At most this many records (default 0 = unlimited); a new record
         * beyond it throws {@link StoreFullException}. Checked by listing,
         * so it costs a list per save.
         */
        public Builder maxRecords(int maxRecords) {
            if (maxRecords < 0) {
                throw new IllegalArgumentException("maxRecords must not be negative");
            }
            this.maxRecords = maxRecords;
            return this;
        }

        public S3Store build() {
            return new S3Store(this);
        }
    }
}

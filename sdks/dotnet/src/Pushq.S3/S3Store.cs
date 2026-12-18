using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Amazon.S3;
using Amazon.S3.Model;

namespace Pushq.S3
{
    /// <summary>Options for <see cref="S3Store"/>.</summary>
    public sealed class S3StoreOptions
    {
        /// <summary>Key prefix for everything the store writes. Default "pushq/"; a missing trailing "/" is added.</summary>
        public string Prefix { get; set; } = "pushq/";
        /// <summary>Server-side encryption for every object: null (bucket default), "AES256" or "aws:kms".</summary>
        public string? ServerSideEncryption { get; set; }
        /// <summary>KMS key ID or ARN when <see cref="ServerSideEncryption"/> is "aws:kms" (null: the AWS managed key).</summary>
        public string? KmsKeyId { get; set; }
        /// <summary>Most records the store accepts (checked by listing on each new record). Null (default): unlimited.</summary>
        public int? MaxRecords { get; set; }
    }

    /// <summary>
    /// A pushq fallback store in an S3 bucket (or S3-compatible storage): records at
    /// <c>&lt;prefix&gt;pending/&lt;key&gt;.json</c>, claim locks at <c>&lt;prefix&gt;locks/&lt;key&gt;.lock</c>.
    /// Claims use S3 conditional writes (If-None-Match / If-Match). On storage without them the
    /// store falls back to plain writes; a task is then still never created twice, because
    /// pushq deduplicates task IDs. The client needs s3:PutObject, s3:GetObject and
    /// s3:DeleteObject on <c>&lt;bucket&gt;/&lt;prefix&gt;*</c>, and s3:ListBucket for the prefix.
    /// </summary>
    /// <example>
    /// <code>
    /// using var pushq = new PushqClient(new PushqClientOptions
    /// {
    ///     ApiKey = apiKey,
    ///     Fallback = new FallbackOptions { Store = new S3Store(new AmazonS3Client(), "my-bucket") },
    /// });
    /// </code>
    /// </example>
    public sealed class S3Store : IFallbackStore, IDisposable
    {
        private static readonly TimeSpan UnreadableLease = TimeSpan.FromSeconds(60);
        private readonly IAmazonS3 _s3;
        private readonly bool _ownsClient;
        private readonly string _bucket;
        private readonly string _prefix;
        private readonly ServerSideEncryptionMethod? _sse;
        private readonly string? _kmsKeyId;
        private readonly int? _maxRecords;

        /// <summary>Uses <paramref name="client"/> (not disposed by the store).</summary>
        public S3Store(IAmazonS3 client, string bucket, S3StoreOptions? options = null)
            : this(client ?? throw new ArgumentNullException(nameof(client)), false, bucket, options)
        {
        }

        /// <summary>
        /// Builds an <see cref="AmazonS3Client"/> from the standard AWS credential and region
        /// chain (environment, profile, instance role, …), disposed with the store.
        /// </summary>
        public S3Store(string bucket, S3StoreOptions? options = null)
            : this(new AmazonS3Client(), true, bucket, options)
        {
        }

        private S3Store(IAmazonS3 client, bool ownsClient, string bucket, S3StoreOptions? options)
        {
            if (string.IsNullOrEmpty(bucket)) throw new ArgumentException("bucket is required", nameof(bucket));
            var o = options ?? new S3StoreOptions();
            if (o.MaxRecords != null && o.MaxRecords <= 0) throw new ArgumentOutOfRangeException(nameof(options), "MaxRecords must be positive");
            _s3 = client;
            _ownsClient = ownsClient;
            _bucket = bucket;
            var prefix = o.Prefix ?? "";
            _prefix = prefix.Length == 0 || prefix.EndsWith("/", StringComparison.Ordinal) ? prefix : prefix + "/";
            switch (o.ServerSideEncryption)
            {
                case null:
                    if (o.KmsKeyId != null) throw new ArgumentException("KmsKeyId needs ServerSideEncryption = \"aws:kms\"", nameof(options));
                    break;
                case "AES256":
                    if (o.KmsKeyId != null) throw new ArgumentException("KmsKeyId needs ServerSideEncryption = \"aws:kms\"", nameof(options));
                    _sse = ServerSideEncryptionMethod.AES256;
                    break;
                case "aws:kms":
                    _sse = ServerSideEncryptionMethod.AWSKMS;
                    _kmsKeyId = o.KmsKeyId;
                    break;
                default:
                    throw new ArgumentException("ServerSideEncryption must be null, \"AES256\" or \"aws:kms\"", nameof(options));
            }
            _maxRecords = o.MaxRecords;
        }

        /// <summary>The bucket.</summary>
        public string Bucket => _bucket;
        /// <summary>The key prefix (ends with "/" unless empty).</summary>
        public string Prefix => _prefix;

        /// <inheritdoc/>
        public async Task PutAsync(string key, byte[] data, CancellationToken ct = default)
        {
            if (data == null) throw new ArgumentNullException(nameof(data));
            var objectKey = RecordKey(key);
            if (_maxRecords != null)
            {
                var keys = await ListAsync(ct).ConfigureAwait(false);
                if (keys.Count >= _maxRecords.Value && !Contains(keys, key))
                    throw new StoreFullException($"pushq: S3 fallback store s3://{_bucket}/{_prefix} holds {keys.Count} records (max {_maxRecords})");
            }
            await _s3.PutObjectAsync(NewPut(objectKey, data), ct).ConfigureAwait(false);
        }

        /// <inheritdoc/>
        public async Task<byte[]?> GetAsync(string key, CancellationToken ct = default)
            => (await GetObjectAsync(RecordKey(key), ct).ConfigureAwait(false))?.Data;

        /// <inheritdoc/>
        public async Task<IReadOnlyList<string>> ListAsync(CancellationToken ct = default)
        {
            var dir = _prefix + "pending/";
            var keys = new List<string>();
            var req = new ListObjectsV2Request { BucketName = _bucket, Prefix = dir };
            while (true)
            {
                var resp = await _s3.ListObjectsV2Async(req, ct).ConfigureAwait(false);
                if (resp.S3Objects != null)
                {
                    foreach (var o in resp.S3Objects)
                    {
                        var name = o.Key.Substring(dir.Length);
                        if (name.EndsWith(".json", StringComparison.Ordinal) && name.IndexOf('/') < 0 && name.Length > 5)
                            keys.Add(name.Substring(0, name.Length - 5));
                    }
                }
                if (resp.IsTruncated != true || string.IsNullOrEmpty(resp.NextContinuationToken)) break;
                req.ContinuationToken = resp.NextContinuationToken;
            }
            return keys;
        }

        /// <inheritdoc/>
        public async Task DeleteAsync(string key, CancellationToken ct = default)
        {
            await _s3.DeleteObjectAsync(new DeleteObjectRequest { BucketName = _bucket, Key = RecordKey(key) }, ct).ConfigureAwait(false);
            await _s3.DeleteObjectAsync(new DeleteObjectRequest { BucketName = _bucket, Key = LockKey(key) }, ct).ConfigureAwait(false);
        }

        /// <inheritdoc/>
        public async Task<bool> TryClaimAsync(string key, string owner, TimeSpan lease, CancellationToken ct = default)
        {
            if (string.IsNullOrEmpty(owner)) throw new ArgumentException("owner is required", nameof(owner));
            var lockKey = LockKey(key);
            var body = Lock(owner, DateTimeOffset.UtcNow + lease);

            // No lock yet: create it only if it doesn't exist.
            var put = NewPut(lockKey, body);
            put.IfNoneMatch = "*";
            var created = await ConditionalPutAsync(put, ct).ConfigureAwait(false);
            if (created != null) return created.Value;

            var existing = await GetObjectAsync(lockKey, ct).ConfigureAwait(false);
            if (existing == null)
            {
                // Released meanwhile: one more try.
                put = NewPut(lockKey, body);
                put.IfNoneMatch = "*";
                return await ConditionalPutAsync(put, ct).ConfigureAwait(false) ?? false;
            }
            // Held (even by this owner) until it expires. A lock that isn't valid JSON expires
            // one lease (60s) after it was last modified.
            var expiresAt = TryParseLock(existing.Data, out _, out var exp) ? exp : existing.LastModified + UnreadableLease;
            if (expiresAt > DateTimeOffset.UtcNow) return false;

            // Expired: take it over only if nobody changed it meanwhile.
            put = NewPut(lockKey, body);
            put.IfMatch = existing.ETag;
            return await ConditionalPutAsync(put, ct).ConfigureAwait(false) ?? false;
        }

        /// <inheritdoc/>
        public async Task ReleaseAsync(string key, string owner, CancellationToken ct = default)
        {
            var lockKey = LockKey(key);
            var existing = await GetObjectAsync(lockKey, ct).ConfigureAwait(false);
            if (existing != null && TryParseLock(existing.Data, out var holder, out _) && holder == owner)
                await _s3.DeleteObjectAsync(new DeleteObjectRequest { BucketName = _bucket, Key = lockKey }, ct).ConfigureAwait(false);
        }

        /// <summary>Disposes the S3 client if the store created it.</summary>
        public void Dispose()
        {
            if (_ownsClient) _s3.Dispose();
        }

        // --- helpers ---

        // true: written; false: the condition failed (someone else holds the lock);
        // null: the lock already exists (If-None-Match failed).
        private async Task<bool?> ConditionalPutAsync(PutObjectRequest put, CancellationToken ct)
        {
            var ifNoneMatch = put.IfNoneMatch != null;
            try
            {
                await _s3.PutObjectAsync(put, ct).ConfigureAwait(false);
                return true;
            }
            catch (AmazonS3Exception e) when (e.StatusCode == HttpStatusCode.PreconditionFailed)
            {
                return ifNoneMatch ? (bool?)null : false;
            }
            catch (AmazonS3Exception e) when (e.StatusCode == HttpStatusCode.Conflict)
            {
                return false; // ConditionalRequestConflict: a concurrent conditional write won
            }
            catch (AmazonS3Exception e) when (e.StatusCode == HttpStatusCode.NotImplemented
                                              || (e.StatusCode == HttpStatusCode.BadRequest && e.ErrorCode == "InvalidArgument"))
            {
                // No conditional writes on this storage: write unconditionally. Two clients
                // may then both send a record; pushq's task-ID dedup keeps it to one task.
                put.IfNoneMatch = null;
                put.IfMatch = null;
                put.InputStream.Position = 0;
                await _s3.PutObjectAsync(put, ct).ConfigureAwait(false);
                return true;
            }
        }

        private sealed class Fetched
        {
            public Fetched(byte[] data, string etag, DateTimeOffset lastModified)
            {
                Data = data;
                ETag = etag;
                LastModified = lastModified;
            }

            public byte[] Data { get; }
            public string ETag { get; }
            public DateTimeOffset LastModified { get; }
        }

        private async Task<Fetched?> GetObjectAsync(string objectKey, CancellationToken ct)
        {
            try
            {
                using var resp = await _s3.GetObjectAsync(new GetObjectRequest { BucketName = _bucket, Key = objectKey }, ct).ConfigureAwait(false);
                using var ms = new MemoryStream();
                await resp.ResponseStream.CopyToAsync(ms, 81920, ct).ConfigureAwait(false);
                var modified = resp.LastModified is DateTime lm
                    ? new DateTimeOffset(DateTime.SpecifyKind(lm.ToUniversalTime(), DateTimeKind.Utc))
                    : DateTimeOffset.UtcNow;
                return new Fetched(ms.ToArray(), resp.ETag ?? "", modified);
            }
            catch (AmazonS3Exception e) when (e.StatusCode == HttpStatusCode.NotFound || e.ErrorCode == "NoSuchKey")
            {
                return null;
            }
        }

        private PutObjectRequest NewPut(string objectKey, byte[] data)
        {
            var req = new PutObjectRequest
            {
                BucketName = _bucket,
                Key = objectKey,
                InputStream = new MemoryStream(data, false),
                ContentType = "application/json",
                AutoCloseStream = false,
            };
            if (_sse != null) req.ServerSideEncryptionMethod = _sse;
            if (_kmsKeyId != null) req.ServerSideEncryptionKeyManagementServiceKeyId = _kmsKeyId;
            return req;
        }

        private string RecordKey(string key) => _prefix + "pending/" + CheckKey(key) + ".json";

        private string LockKey(string key) => _prefix + "locks/" + CheckKey(key) + ".lock";

        private static string CheckKey(string key)
        {
            if (string.IsNullOrEmpty(key) || key.IndexOf('/') >= 0 || key.IndexOf('\\') >= 0)
                throw new ArgumentException("pushq: invalid store key", nameof(key));
            return key;
        }

        private static bool Contains(IReadOnlyList<string> keys, string key)
        {
            foreach (var k in keys)
            {
                if (string.Equals(k, key, StringComparison.Ordinal)) return true;
            }
            return false;
        }

        // The pushq lock object (shared by every SDK): {"owner":"…","expires_at":"RFC 3339"}.
        private static byte[] Lock(string owner, DateTimeOffset expiresAt)
            => Encoding.UTF8.GetBytes(new JsonObject
            {
                ["owner"] = owner,
                ["expires_at"] = expiresAt.ToUniversalTime().ToString("yyyy-MM-dd'T'HH:mm:ss.FFF'Z'", CultureInfo.InvariantCulture),
            }.ToJsonString());

        private static bool TryParseLock(byte[] data, out string owner, out DateTimeOffset expiresAt)
        {
            owner = "";
            expiresAt = default;
            try
            {
                if (!(JsonNode.Parse(data) is JsonObject o)) return false;
                if (!(o["owner"] is JsonValue ov && ov.TryGetValue<string>(out var ow))) return false;
                if (!(o["expires_at"] is JsonValue ev && ev.TryGetValue<string>(out var es))) return false;
                if (!DateTimeOffset.TryParse(es, CultureInfo.InvariantCulture,
                        DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var exp)) return false;
                owner = ow;
                expiresAt = exp;
                return true;
            }
            catch (JsonException)
            {
                return false;
            }
        }
    }
}

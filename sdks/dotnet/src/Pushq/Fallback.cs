using System;
using System.Collections.Generic;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;

[assembly: InternalsVisibleTo("Pushq.Tests")]

namespace Pushq
{
    /// <summary>
    /// Where <see cref="PushqClient.EnqueueAsync"/> keeps tasks it could not send because pushq
    /// was unreachable or failing, until the client sends them later. Byte-oriented so a store
    /// never depends on SDK types; records written by any pushq SDK (any language) can be
    /// read by any other. Implementations must be safe to use from several threads and
    /// processes at once. Built in: <see cref="DirectoryStore"/>, and <c>Pushq.S3.S3Store</c>
    /// in the Pushq.S3 package.
    /// </summary>
    public interface IFallbackStore
    {
        /// <summary>
        /// Creates or replaces the record <paramref name="key"/>. Throws
        /// <see cref="StoreFullException"/> when the store's limits are hit.
        /// </summary>
        Task PutAsync(string key, byte[] data, CancellationToken ct = default);

        /// <summary>The record's bytes, or null when it doesn't exist.</summary>
        Task<byte[]?> GetAsync(string key, CancellationToken ct = default);

        /// <summary>The keys of all records (all pages).</summary>
        Task<IReadOnlyList<string>> ListAsync(CancellationToken ct = default);

        /// <summary>Deletes the record and its lock. A missing record is not an error.</summary>
        Task DeleteAsync(string key, CancellationToken ct = default);

        /// <summary>
        /// Takes the lock on <paramref name="key"/> for <paramref name="lease"/>: true when there
        /// was no lock or it had expired (it is taken over), false while an unexpired lock exists,
        /// even one held by <paramref name="owner"/>. A lock object that isn't valid JSON counts as
        /// expired 60 seconds after it was last modified.
        /// </summary>
        Task<bool> TryClaimAsync(string key, string owner, TimeSpan lease, CancellationToken ct = default);

        /// <summary>Removes the lock on <paramref name="key"/> if <paramref name="owner"/> still holds it (best effort).</summary>
        Task ReleaseAsync(string key, string owner, CancellationToken ct = default);
    }

    /// <summary>Thrown by <see cref="IFallbackStore.PutAsync"/> when the store's limits are reached.</summary>
    public sealed class StoreFullException : Exception
    {
        /// <summary>Creates the exception.</summary>
        public StoreFullException(string message) : base(message)
        {
        }
    }

    /// <summary>
    /// Turns on the fallback store (<see cref="PushqClientOptions.Fallback"/>): when
    /// <see cref="PushqClient.EnqueueAsync"/> can't create a task because pushq is unreachable or
    /// failing (after the client's retries), the task is saved in <see cref="Store"/> and sent later.
    /// Client errors (4xx other than 429) are never saved.
    /// </summary>
    public sealed class FallbackOptions
    {
        /// <summary>Where deferred tasks are kept. Required.</summary>
        public IFallbackStore? Store { get; set; }
        /// <summary>Records older than this are dropped (<see cref="OnDropped"/> with "max_age"). Default 24 hours.</summary>
        public TimeSpan MaxAge { get; set; } = TimeSpan.FromHours(24);
        /// <summary>
        /// How often the background flusher looks for records while idle. Default 60 seconds;
        /// <see cref="TimeSpan.Zero"/> polls only at startup, after a deferral and on <see cref="PushqClient.FlushAsync"/>.
        /// </summary>
        public TimeSpan PollInterval { get; set; } = TimeSpan.FromSeconds(60);
        /// <summary>
        /// A record that may already have reached pushq and is older than this is checked with a
        /// GET before it is sent again (pushq forgets task IDs after its dedup window). Default 50 minutes.
        /// </summary>
        public TimeSpan DedupCheckAfter { get; set; } = TimeSpan.FromMinutes(50);
        /// <summary>
        /// Run a background flusher (a pass at startup, about a second after a deferral, and every
        /// <see cref="PollInterval"/>). Default true. It stops when the client is disposed. Short-lived
        /// processes should call <see cref="PushqClient.FlushAsync"/> themselves.
        /// </summary>
        public bool AutoFlush { get; set; } = true;
        /// <summary>A task was saved instead of sent; the exception is the pushq error that caused it.</summary>
        public Action<FallbackRecordInfo, Exception>? OnDeferred { get; set; }
        /// <summary>
        /// A saved task was delivered. The task is null when it already existed and couldn't be
        /// fetched; the flag is true when pushq already had it (an earlier attempt got through).
        /// </summary>
        public Action<FallbackRecordInfo, PushqTask?, bool>? OnDelivered { get; set; }
        /// <summary>
        /// A saved task was discarded: "expired", "max_age", or "rejected: &lt;code&gt;" (pushq refused it;
        /// the exception is set).
        /// </summary>
        public Action<FallbackRecordInfo, string, Exception?>? OnDropped { get; set; }
        /// <summary>A store or flusher error (also unreadable records and 401/403 while flushing).</summary>
        public Action<Exception>? OnError { get; set; }

        internal FallbackOptions Snapshot()
        {
            if (Store == null) throw new ArgumentException("pushq: FallbackOptions.Store is required", nameof(Store));
            if (MaxAge <= TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(MaxAge), "must be positive");
            if (PollInterval < TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(PollInterval), "must not be negative");
            if (DedupCheckAfter < TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(DedupCheckAfter), "must not be negative");
            return (FallbackOptions)MemberwiseClone();
        }
    }

    /// <summary>A saved task, as passed to the <see cref="FallbackOptions"/> callbacks.</summary>
    public sealed class FallbackRecordInfo
    {
        internal FallbackRecordInfo(string queue, string taskId, DateTimeOffset savedAt, int attempts, string key)
        {
            Queue = queue;
            TaskId = taskId;
            SavedAt = savedAt;
            Attempts = attempts;
            Key = key;
        }

        /// <summary>The queue name.</summary>
        public string Queue { get; }
        /// <summary>The task ID (always set; generated if the caller gave none).</summary>
        public string TaskId { get; }
        /// <summary>When the record was first saved.</summary>
        public DateTimeOffset SavedAt { get; }
        /// <summary>How many attempts to send it have failed so far.</summary>
        public int Attempts { get; }
        /// <summary>The record's key in the store.</summary>
        public string Key { get; }
    }

    /// <summary>Outcome of <see cref="PushqClient.EnqueueAsync"/> or one item of <see cref="PushqClient.EnqueueTasksAsync(string, IEnumerable{TaskCreate}, QueueConfig?, CancellationToken)"/>.</summary>
    public enum EnqueueStatus
    {
        /// <summary>pushq created the task.</summary>
        Created,
        /// <summary>pushq was unreachable or failing; the task was saved in the fallback store and will be sent later.</summary>
        Deferred,
        /// <summary>pushq rejected this item of a batch (never for a single enqueue, which throws instead).</summary>
        Failed,
    }

    /// <summary>Result of <see cref="PushqClient.EnqueueAsync"/>.</summary>
    public sealed class EnqueueResult
    {
        internal EnqueueResult(EnqueueStatus status, string taskId, PushqTask? task, Exception? error)
        {
            Status = status;
            TaskId = taskId;
            Task = task;
            Error = error;
        }

        /// <summary><see cref="EnqueueStatus.Created"/> or <see cref="EnqueueStatus.Deferred"/>.</summary>
        public EnqueueStatus Status { get; }
        /// <summary>The task's ID, also when deferred.</summary>
        public string TaskId { get; }
        /// <summary>The created task; null when deferred.</summary>
        public PushqTask? Task { get; }
        /// <summary>The pushq error that caused the deferral (a <see cref="PushqException"/> or a transport exception); null when created.</summary>
        public Exception? Error { get; }
    }

    /// <summary>Per-item result of <see cref="PushqClient.EnqueueTasksAsync(string, IEnumerable{TaskCreate}, QueueConfig?, CancellationToken)"/>, in request order.</summary>
    public sealed class EnqueueItemResult
    {
        internal EnqueueItemResult(int index, EnqueueStatus status, string taskId, PushqTask? task, BatchError? itemError, Exception? error)
        {
            Index = index;
            Status = status;
            TaskId = taskId;
            Task = task;
            ItemError = itemError;
            Error = error;
        }

        /// <summary>Index in the request.</summary>
        public int Index { get; }
        /// <summary>Created, Deferred or Failed.</summary>
        public EnqueueStatus Status { get; }
        /// <summary>The task's ID.</summary>
        public string TaskId { get; }
        /// <summary>The created task, when <see cref="EnqueueStatus.Created"/>.</summary>
        public PushqTask? Task { get; }
        /// <summary>The item's error from pushq: why it failed, or the per-item <c>internal</c> error that deferred it.</summary>
        public BatchError? ItemError { get; }
        /// <summary>The pushq error that caused the deferral; null unless <see cref="EnqueueStatus.Deferred"/>.</summary>
        public Exception? Error { get; }
    }

    /// <summary>What one <see cref="PushqClient.FlushAsync"/> pass did.</summary>
    public sealed class FlushReport
    {
        internal FlushReport(int delivered, int dropped, int remaining, IReadOnlyList<Exception> errors)
        {
            Delivered = delivered;
            Dropped = dropped;
            Remaining = remaining;
            Errors = errors;
        }

        /// <summary>Records sent (or found already in pushq) and removed.</summary>
        public int Delivered { get; }
        /// <summary>Records discarded (expired, too old, or rejected by pushq).</summary>
        public int Dropped { get; }
        /// <summary>Records still in the store after the pass, as far as this pass saw.</summary>
        public int Remaining { get; }
        /// <summary>Errors reported to <see cref="FallbackOptions.OnError"/> during the pass.</summary>
        public IReadOnlyList<Exception> Errors { get; }
    }

    /// <summary>A stored record could not be used (invalid JSON or an unsupported version); it is left in place.</summary>
    public sealed class FallbackRecordException : Exception
    {
        internal FallbackRecordException(string key, string message, Exception? inner = null)
            : base($"pushq: fallback record {key}: {message}", inner)
        {
            Key = key;
        }

        /// <summary>The record's key in the store.</summary>
        public string Key { get; }
    }

    // A record in the format shared by every pushq SDK (v1). Unknown top-level
    // fields are kept when the record is rewritten.
    internal sealed class FallbackRecord
    {
        private readonly JsonObject _obj;

        private FallbackRecord(JsonObject obj, string baseUrl, string queue, string taskId, JsonObject request,
            DateTimeOffset savedAt, bool mayHaveApplied, int attempts, string lastError)
        {
            _obj = obj;
            BaseUrl = baseUrl;
            Queue = queue;
            TaskId = taskId;
            Request = request;
            SavedAt = savedAt;
            MayHaveApplied = mayHaveApplied;
            Attempts = attempts;
            LastError = lastError;
        }

        public string BaseUrl { get; }
        public string Queue { get; }
        public string TaskId { get; }
        public JsonObject Request { get; }
        public DateTimeOffset SavedAt { get; }
        public bool MayHaveApplied { get; set; }
        public int Attempts { get; set; }
        public string LastError { get; set; }

        public DateTimeOffset? ExpiresAt
            => Request["expires_at"] is JsonValue v && v.TryGetValue<string>(out var s) && TryParseTime(s, out var t) ? t : (DateTimeOffset?)null;

        public string Key => KeyFor(BaseUrl, Queue, TaskId);

        public FallbackRecordInfo Info(string key) => new FallbackRecordInfo(Queue, TaskId, SavedAt, Attempts, key);

        // First 32 hex chars of SHA-256(base_url + "\n" + queue + "\n" + task_id).
        internal static string KeyFor(string baseUrl, string queue, string taskId)
        {
            using var sha = SHA256.Create();
            var hash = sha.ComputeHash(Encoding.UTF8.GetBytes(baseUrl + "\n" + queue + "\n" + taskId));
            var sb = new StringBuilder(32);
            for (var i = 0; i < 16; i++) sb.Append(hash[i].ToString("x2", CultureInfo.InvariantCulture));
            return sb.ToString();
        }

        // wire: the create-task body as sent (snake_case). Relative timing becomes
        // absolute, measured from the first attempt.
        internal static FallbackRecord Create(string baseUrl, string queue, string taskId, Dictionary<string, object?> wire,
            Dictionary<string, object?>? createQueue, DateTimeOffset firstAttempt, DateTimeOffset now, bool mayHaveApplied,
            int attempts, string lastError)
        {
            var request = (JsonObject)JsonSerializer.SerializeToNode(wire, Json.Options)!;
            if (createQueue != null) request["create_queue"] = JsonSerializer.SerializeToNode(createQueue, Json.Options);
            Absolute(request, "delay_seconds", "schedule_time", firstAttempt);
            Absolute(request, "expire_after_seconds", "expires_at", firstAttempt);
            var obj = new JsonObject();
            var rec = new FallbackRecord(obj, baseUrl, queue, taskId, request, now, mayHaveApplied, attempts, lastError);
            return rec;
        }

        private static void Absolute(JsonObject request, string relative, string absolute, DateTimeOffset from)
        {
            if (!(request[relative] is JsonValue v)) return;
            var seconds = v.GetValue<double>();
            request.Remove(relative);
            request[absolute] = Time(from + TimeSpan.FromMilliseconds(Math.Round(seconds * 1000)));
        }

        // RFC 3339 UTC with up to millisecond precision (trailing zeros dropped).
        internal static string Time(DateTimeOffset t)
            => t.ToUniversalTime().ToString("yyyy-MM-dd'T'HH:mm:ss.FFF'Z'", CultureInfo.InvariantCulture);

        internal static bool TryParseTime(string s, out DateTimeOffset t)
            => DateTimeOffset.TryParse(s, CultureInfo.InvariantCulture,
                DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out t);

        internal byte[] Serialize()
        {
            _obj["v"] = 1;
            _obj["base_url"] = BaseUrl;
            _obj["queue"] = Queue;
            _obj["task_id"] = TaskId;
            _obj["request"] = Request.DeepClone();
            _obj["saved_at"] = Time(SavedAt);
            _obj["may_have_applied"] = MayHaveApplied;
            _obj["attempts"] = Attempts;
            _obj["last_error"] = LastError;
            return Encoding.UTF8.GetBytes(_obj.ToJsonString());
        }

        // Throws FallbackRecordException for invalid JSON, a missing field or v != 1.
        internal static FallbackRecord Parse(byte[] data, string key)
        {
            JsonObject obj;
            try
            {
                obj = JsonNode.Parse(data) as JsonObject ?? throw new FallbackRecordException(key, "not a JSON object");
            }
            catch (JsonException e)
            {
                throw new FallbackRecordException(key, "invalid JSON", e);
            }
            try
            {
                var v = obj["v"] is JsonValue vv && vv.TryGetValue<int>(out var vi) ? vi : -1;
                if (v != 1) throw new FallbackRecordException(key, "unsupported version " + (obj["v"]?.ToJsonString() ?? "(missing)"));
                var request = obj["request"] as JsonObject ?? throw new FallbackRecordException(key, "request is missing");
                if (!TryParseTime(Str(obj, "saved_at", key), out var savedAt))
                    throw new FallbackRecordException(key, "invalid saved_at");
                var attempts = obj["attempts"] is JsonValue av && av.TryGetValue<int>(out var a) ? a : 0;
                var mha = obj["may_have_applied"] is JsonValue mv && mv.TryGetValue<bool>(out var m) && m;
                var lastError = obj["last_error"] is JsonValue lv && lv.TryGetValue<string>(out var le) ? le : "";
                return new FallbackRecord(obj, Str(obj, "base_url", key), Str(obj, "queue", key), Str(obj, "task_id", key),
                    request, savedAt, mha, attempts, lastError);
            }
            catch (Exception e) when (e is InvalidOperationException || e is FormatException)
            {
                throw new FallbackRecordException(key, "invalid field", e);
            }
        }

        private static string Str(JsonObject obj, string name, string key)
            => obj[name] is JsonValue v && v.TryGetValue<string>(out var s) && s.Length > 0
                ? s
                : throw new FallbackRecordException(key, name + " is missing");

        internal string RequestJson => Request.ToJsonString();
    }

    // The lock object: {"owner":"<16 hex>","expires_at":"RFC3339"}.
    internal static class FallbackLock
    {
        // How long a lock that isn't valid JSON counts as held, from its modification time.
        internal static readonly TimeSpan UnreadableLease = TimeSpan.FromSeconds(60);

        internal static byte[] Create(string owner, DateTimeOffset expiresAt)
            => Encoding.UTF8.GetBytes(new JsonObject { ["owner"] = owner, ["expires_at"] = FallbackRecord.Time(expiresAt) }.ToJsonString());

        // False when the bytes aren't a lock (treated as expired by callers).
        internal static bool TryParse(byte[] data, out string owner, out DateTimeOffset expiresAt)
        {
            owner = "";
            expiresAt = default;
            try
            {
                if (!(JsonNode.Parse(data) is JsonObject o)) return false;
                if (!(o["owner"] is JsonValue ov && ov.TryGetValue<string>(out var ow))) return false;
                if (!(o["expires_at"] is JsonValue ev && ev.TryGetValue<string>(out var es) && FallbackRecord.TryParseTime(es, out var exp))) return false;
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

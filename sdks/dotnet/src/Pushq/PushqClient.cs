using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Runtime.ExceptionServices;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace Pushq
{
    /// <summary>Thrown for any non-2xx API response (RFC 9457 problem+json).</summary>
    public sealed class PushqException : Exception
    {
        /// <summary>Creates the exception.</summary>
        public PushqException(int status, string code, string detail)
            : base($"pushq: {code} ({status}): {detail}")
        {
            Status = status;
            Code = code;
            Detail = detail;
        }

        /// <summary>HTTP status code.</summary>
        public int Status { get; }
        /// <summary>Stable machine code: already_exists, not_found, failed_precondition, invalid_argument, …</summary>
        public string Code { get; }
        /// <summary>Human-readable detail from the server.</summary>
        public string Detail { get; }

        /// <summary>Whether <see cref="Code"/> is <paramref name="code"/>, e.g. <c>ex.IsCode("already_exists")</c>.</summary>
        public bool IsCode(string code) => string.Equals(Code, code, StringComparison.Ordinal);
    }

    /// <summary>Options for <see cref="PushqClient"/>.</summary>
    public sealed class PushqClientOptions
    {
        /// <summary>
        /// Server URL, e.g. "http://localhost:8080" when self-hosting. Defaults to
        /// the hosted API, <see cref="PushqClient.DefaultBaseUrl"/>.
        /// </summary>
        public string BaseUrl { get; set; } = PushqClient.DefaultBaseUrl;
        /// <summary>API key sent as a bearer token. Null against an unauthenticated dev server.</summary>
        public string? ApiKey { get; set; }
        /// <summary>Timeout of each attempt (see <see cref="Retry"/>). Default 30 seconds. Ignored when <see cref="HttpClient"/> is supplied.</summary>
        public TimeSpan Timeout { get; set; } = TimeSpan.FromSeconds(30);
        /// <summary>
        /// HttpClient to use (e.g. from IHttpClientFactory). The client does not
        /// dispose a supplied instance.
        /// </summary>
        public HttpClient? HttpClient { get; set; }
        /// <summary>
        /// How <see cref="TaskCreate.JsonBody"/> values are serialized. Null uses
        /// System.Text.Json defaults, so the receiver gets the same JSON as
        /// <c>JsonSerializer.Serialize(body)</c>. Pass your app's options (e.g.
        /// <c>JsonSerializerOptions.Web</c> for camelCase) to match what your
        /// endpoint expects.
        /// </summary>
        public JsonSerializerOptions? JsonBodySerializerOptions { get; set; }
        /// <summary>
        /// Automatic retries of failures caused by pushq or the network. On by default
        /// (30 second budget per call). <see cref="RetryOptions.None"/> or null disables them.
        /// </summary>
        public RetryOptions? Retry { get; set; } = new RetryOptions();
        /// <summary>
        /// Opt-in fallback store: <see cref="PushqClient.EnqueueAsync"/> saves tasks it can't send because
        /// pushq is unreachable or failing, and the client sends them later. Null (default) turns it off.
        /// </summary>
        public FallbackOptions? Fallback { get; set; }
    }

    /// <summary>
    /// Client for the pushq REST API. Thread-safe; create one and reuse it.
    /// </summary>
    /// <example>
    /// <code>
    /// using var pushq = new PushqClient(apiKey: "pq_…"); // hosted API; or pass your server's URL first
    /// await pushq.UpsertQueueAsync("emails", new QueueConfig {
    ///     RateLimits = new RateLimits { MaxDispatchesPerSecond = 50 },
    ///     Target = new Target { BaseUrl = "https://api.example.com" },
    /// });
    /// await pushq.CreateTaskAsync("emails", new TaskCreate {
    ///     Path = "/send", JsonBody = new { to = "a@example.com" }, Delay = TimeSpan.FromMinutes(5),
    /// });
    /// </code>
    /// </example>
    public sealed partial class PushqClient : IDisposable, IAsyncDisposable
    {
        private readonly HttpClient _http;
        private readonly bool _ownsHttp;
        private readonly string _base;
        private readonly string? _apiKey;
        private readonly JsonSerializerOptions _bodyOptions;
        private readonly RetryOptions? _retry; // null: retries disabled

        /// <summary>The hosted pushq API, used when no base URL is given.</summary>
        public const string DefaultBaseUrl = "https://api.pushqueue.dev";

        /// <summary>
        /// Creates a client for <paramref name="baseUrl"/>, or for the hosted API
        /// (<see cref="DefaultBaseUrl"/>) when it is null or empty.
        /// </summary>
        public PushqClient(string? baseUrl = null, string? apiKey = null)
            : this(new PushqClientOptions { BaseUrl = baseUrl ?? DefaultBaseUrl, ApiKey = apiKey })
        {
        }

        /// <summary>Creates a client from options.</summary>
        public PushqClient(PushqClientOptions options)
        {
            if (options == null) throw new ArgumentNullException(nameof(options));
            _base = (string.IsNullOrWhiteSpace(options.BaseUrl) ? DefaultBaseUrl : options.BaseUrl.Trim()).TrimEnd('/');
            _apiKey = options.ApiKey;
            _bodyOptions = options.JsonBodySerializerOptions ?? Wire.DefaultBodyOptions;
            var retry = options.Retry?.Snapshot();
            _retry = retry != null && retry.MaxElapsed > TimeSpan.Zero ? retry : null;
            if (options.HttpClient != null)
            {
                _http = options.HttpClient;
            }
            else
            {
                _http = new HttpClient { Timeout = options.Timeout };
                _ownsHttp = true;
            }
            if (options.Fallback != null)
            {
                _fallback = options.Fallback.Snapshot();
                _store = _fallback.Store!;
                if (_fallback.AutoFlush) StartFlusher();
            }
        }

        // --- queues ---

        /// <summary>Creates the queue or replaces its configuration (idempotent; never changes run state).</summary>
        public Task<Queue> UpsertQueueAsync(string name, QueueConfig? config = null, CancellationToken ct = default)
            => SendAsync<Queue>(HttpMethod.Put, QueuePath(name), Wire.QueueConfig(config ?? new QueueConfig(), null), ct);

        /// <summary>
        /// Creates a queue; throws <see cref="PushqException"/> with code already_exists if it exists.
        /// If an earlier attempt of this call created it before failing, the queue is returned.
        /// </summary>
        public async Task<Queue> CreateQueueAsync(string name, QueueConfig? config = null, CancellationToken ct = default)
        {
            var path = QueuePath(name);
            var body = Wire.QueueConfig(config ?? new QueueConfig(), null);
            body["name"] = name;
            var reply = await ExecuteAsync(HttpMethod.Post, "/v1/queues", Serialize(body), RetryClass.Safe, ct).ConfigureAwait(false);
            if (IsAlreadyExistsAfterRetry(reply))
            {
                var existing = await TryGetAsync<Queue>(path, ct).ConfigureAwait(false);
                if (existing != null) return existing;
            }
            return Parse<Queue>(reply);
        }

        /// <summary>Gets a queue.</summary>
        public Task<Queue> GetQueueAsync(string name, CancellationToken ct = default)
            => SendAsync<Queue>(HttpMethod.Get, QueuePath(name), null, ct);

        /// <summary>
        /// Updates only the fields that are set (can set the state, including Disabled, and set or
        /// clear a temporary <see cref="QueuePatch.RateLimitOverride"/>).
        /// </summary>
        public Task<Queue> PatchQueueAsync(string name, QueuePatch patch, CancellationToken ct = default)
        {
            if (patch == null) throw new ArgumentNullException(nameof(patch));
            return SendAsync<Queue>(new HttpMethod("PATCH"), QueuePath(name), Wire.QueuePatch(patch), ct);
        }

        /// <summary>Lists queues. Needs a key or role allowed to list (admin key, or any dashboard user).</summary>
        public async Task<Page<Queue>> ListQueuesAsync(ListQueuesOptions? options = null, CancellationToken ct = default)
        {
            var o = options ?? new ListQueuesOptions();
            var w = await SendAsync<QueueList>(HttpMethod.Get, "/v1/queues" + Query(
                ("name_prefix", o.NamePrefix),
                ("state", o.State == null ? null : Wire.Lower(o.State.Value)),
                ("task_counts", o.TaskCounts ? "true" : null),
                ("page_size", o.PageSize?.ToString(CultureInfo.InvariantCulture)),
                ("page_token", o.PageToken)), null, ct).ConfigureAwait(false);
            return new Page<Queue>(w.Queues ?? new List<Queue>(), w.NextPageToken);
        }

        /// <summary>
        /// Counts queues by run state, optionally only names starting with <paramref name="namePrefix"/>
        /// (e.g. "user/" for a folder). Needs the same access as <see cref="ListQueuesAsync"/>.
        /// </summary>
        public Task<QueueCounts> CountQueuesAsync(string? namePrefix = null, CancellationToken ct = default)
            => SendAsync<QueueCounts>(HttpMethod.Get, "/v1/queues:count" + Query(("name_prefix", namePrefix)), null, ct);

        /// <summary>Deletes a queue and every task in it. Needs permission to delete queues.</summary>
        public Task DeleteQueueAsync(string name, CancellationToken ct = default)
            => DeleteAsync(QueuePath(name), ct);

        /// <summary>Pauses dispatch (tasks are still accepted).</summary>
        public Task<Queue> PauseQueueAsync(string name, CancellationToken ct = default)
            => SendAsync<Queue>(HttpMethod.Post, QueuePath(name) + ":pause", null, ct);

        /// <summary>Resumes dispatch.</summary>
        public Task<Queue> ResumeQueueAsync(string name, CancellationToken ct = default)
            => SendAsync<Queue>(HttpMethod.Post, QueuePath(name) + ":resume", null, ct);

        /// <summary>
        /// Deletes every task created up to now (task IDs become reusable). Retried only when the
        /// request can't have reached the server (connection refused, DNS failure) or on 429.
        /// </summary>
        public Task<Queue> PurgeQueueAsync(string name, CancellationToken ct = default)
            => SendAsync<Queue>(HttpMethod.Post, QueuePath(name) + ":purge", null, ct, RetryClass.NotSent);

        /// <summary>Gets live statistics, optionally only for task IDs starting with <paramref name="idPrefix"/>.</summary>
        public Task<QueueStats> GetQueueStatsAsync(string name, string? idPrefix = null, CancellationToken ct = default)
            => SendAsync<QueueStats>(HttpMethod.Get, QueuePath(name) + "/stats" + Query(("id_prefix", idPrefix)), null, ct);

        // --- tasks ---

        /// <summary>
        /// Enqueues a task. Throws already_exists when <see cref="TaskCreate.TaskId"/> was used recently.
        /// With retries on, a missing TaskId is filled with a new UUIDv7 (on the wire only; the
        /// <paramref name="task"/> object is not changed) so a retried call can't create a duplicate.
        /// </summary>
        public Task<PushqTask> CreateTaskAsync(string queue, TaskCreate task, CancellationToken ct = default)
        {
            QueuePath(queue);
            return CreateTaskWireAsync(queue, Wire.TaskCreate(task, _bodyOptions, NewTaskId()), null, ct);
        }

        private async Task<PushqTask> CreateTaskWireAsync(string queue, Dictionary<string, object?> wire, CallTrace? trace, CancellationToken ct)
        {
            var path = QueuePath(queue) + "/tasks";
            var reply = await ExecuteAsync(HttpMethod.Post, path, Serialize(wire), RetryClass.Safe, ct, trace).ConfigureAwait(false);
            // An earlier attempt created the task but its response was lost.
            if (IsAlreadyExistsAfterRetry(reply) && wire.TryGetValue("task_id", out var id) && id is string s && s.Length > 0)
            {
                var existing = await TryGetAsync<PushqTask>(TaskPath(queue, s), ct).ConfigureAwait(false);
                if (existing != null) return existing;
            }
            return Parse<PushqTask>(reply);
        }

        /// <summary>Enqueues up to 500 tasks. Not atomic: each item succeeds or fails on its own.</summary>
        public Task<IReadOnlyList<BatchResult>> CreateTasksAsync(string queue, IEnumerable<TaskCreate> tasks, CancellationToken ct = default)
            => CreateTasksAsync(queue, tasks, null, ct);

        /// <summary>
        /// Enqueues up to 500 tasks, first creating the queue from <paramref name="createQueue"/>
        /// if it doesn't exist (an existing queue is used unchanged). Null means don't create.
        /// </summary>
        public Task<IReadOnlyList<BatchResult>> CreateTasksAsync(string queue, IEnumerable<TaskCreate> tasks, QueueConfig? createQueue, CancellationToken ct = default)
        {
            var items = BatchItems(queue, tasks, NewTaskId, "CreateTasksAsync");
            return CreateTasksWireAsync(queue, items, createQueue == null ? null : Wire.QueueConfig(createQueue, null), null, ct);
        }

        private List<Dictionary<string, object?>> BatchItems(string queue, IEnumerable<TaskCreate> tasks, Func<string?> newId, string method)
        {
            QueuePath(queue);
            if (tasks == null) throw new ArgumentNullException(nameof(tasks));
            var list = tasks.ToList();
            if (list.Any(t => t?.CreateQueue != null))
                throw new ArgumentException($"pushq: pass createQueue to {method}, not on a task");
            return list.Select(t => Wire.TaskCreate(t, _bodyOptions, newId())).ToList();
        }

        private async Task<IReadOnlyList<BatchResult>> CreateTasksWireAsync(string queue, List<Dictionary<string, object?>> items,
            Dictionary<string, object?>? createQueue, CallTrace? trace, CancellationToken ct)
        {
            var body = new Dictionary<string, object?> { ["tasks"] = items };
            if (createQueue != null) body["create_queue"] = createQueue;
            var reply = await ExecuteAsync(HttpMethod.Post, QueuePath(queue) + "/tasks:batch", Serialize(body), RetryClass.Safe, ct, trace).ConfigureAwait(false);
            var results = Parse<BatchResponse>(reply).Results ?? new List<BatchResult>();
            if (reply.EarlierAttemptMayHaveRun)
            {
                // Items an earlier, failed attempt already created come back as
                // already_exists: report them as the tasks they are. Only an ID's
                // first occurrence: a repeat within the batch is a real duplicate.
                var firstIndex = new Dictionary<string, int>(StringComparer.Ordinal);
                for (var i = items.Count - 1; i >= 0; i--)
                {
                    if (items[i].TryGetValue("task_id", out var v) && v is string sid && sid.Length > 0) firstIndex[sid] = i;
                }
                for (var i = 0; i < results.Count; i++)
                {
                    var r = results[i];
                    if (r.Error?.Code != "already_exists" || r.Index < 0 || r.Index >= items.Count) continue;
                    if (!(items[r.Index].TryGetValue("task_id", out var id) && id is string s && s.Length > 0)) continue;
                    if (firstIndex[s] != r.Index) continue;
                    var existing = await TryGetAsync<PushqTask>(TaskPath(queue, s), ct).ConfigureAwait(false);
                    if (existing != null) results[i] = new BatchResult { Index = r.Index, Task = existing };
                }
            }
            return results;
        }

        /// <summary>Gets a task.</summary>
        public Task<PushqTask> GetTaskAsync(string queue, string id, TaskView view = TaskView.Basic, CancellationToken ct = default)
            => SendAsync<PushqTask>(HttpMethod.Get,
                TaskPath(queue, id) + Query(("view", view == TaskView.Full ? "full" : null)), null, ct);

        /// <summary>Lists tasks in a queue, newest first.</summary>
        public async Task<Page<PushqTask>> ListTasksAsync(string queue, ListTasksOptions? options = null, CancellationToken ct = default)
        {
            var o = options ?? new ListTasksOptions();
            var w = await SendAsync<TaskList>(HttpMethod.Get, QueuePath(queue) + "/tasks" + Query(
                ("state", o.State == null ? null : Wire.Lower(o.State.Value)),
                ("id_prefix", o.IdPrefix),
                ("view", o.View == null ? null : Wire.Lower(o.View.Value)),
                ("page_size", o.PageSize?.ToString(CultureInfo.InvariantCulture)),
                ("page_token", o.PageToken)), null, ct).ConfigureAwait(false);
            return new Page<PushqTask>(w.Tasks ?? new List<PushqTask>(), w.NextPageToken);
        }

        /// <summary>Deletes a task; its ID stays reserved for the dedup window.</summary>
        public Task DeleteTaskAsync(string queue, string id, CancellationToken ct = default)
            => DeleteAsync(TaskPath(queue, id), ct);

        /// <summary>
        /// Dispatches a task now, bypassing rate limits and the paused state. Retried only when the
        /// request can't have reached the server (connection refused, DNS failure) or on 429.
        /// </summary>
        public Task<PushqTask> RunTaskAsync(string queue, string id, CancellationToken ct = default)
            => SendAsync<PushqTask>(HttpMethod.Post, TaskPath(queue, id) + ":run", null, ct, RetryClass.NotSent);

        /// <summary>Lists a task's delivery attempts, newest first.</summary>
        public async Task<IReadOnlyList<Attempt>> ListAttemptsAsync(string queue, string id, CancellationToken ct = default)
        {
            var w = await SendAsync<AttemptList>(HttpMethod.Get, TaskPath(queue, id) + "/attempts", null, ct).ConfigureAwait(false);
            return w.Attempts ?? new List<Attempt>();
        }

        // --- plumbing ---

        // Queue names may contain "/" (folders); EscapeDataString sends them as %2F
        // so the whole name stays one path segment.
        private static string QueuePath(string name)
        {
            if (string.IsNullOrEmpty(name)) throw new ArgumentException("queue name is required", nameof(name));
            return "/v1/queues/" + Uri.EscapeDataString(name);
        }

        private static string TaskPath(string queue, string id)
        {
            if (string.IsNullOrEmpty(id)) throw new ArgumentException("task id is required", nameof(id));
            return QueuePath(queue) + "/tasks/" + Uri.EscapeDataString(id);
        }

        private static string Query(params (string Key, string? Value)[] pairs)
        {
            var parts = pairs.Where(p => !string.IsNullOrEmpty(p.Value))
                .Select(p => p.Key + "=" + Uri.EscapeDataString(p.Value!)).ToList();
            return parts.Count == 0 ? "" : "?" + string.Join("&", parts);
        }

        private Task<T> SendAsync<T>(HttpMethod method, string path, object? body, CancellationToken ct, RetryClass cls = RetryClass.Safe)
            => SendJsonAsync<T>(method, path, body == null ? null : Serialize(body), cls, ct);

        private async Task<T> SendJsonAsync<T>(HttpMethod method, string path, string? json, RetryClass cls, CancellationToken ct)
            => Parse<T>(await ExecuteAsync(method, path, json, cls, ct).ConfigureAwait(false));

        private async Task DeleteAsync(string path, CancellationToken ct)
        {
            var reply = await ExecuteAsync(HttpMethod.Delete, path, null, RetryClass.Safe, ct).ConfigureAwait(false);
            // A 404 after an attempt that may have reached pushq means that attempt deleted it.
            if (reply.EarlierAttemptMayHaveRun && reply.Status == 404) return;
            Parse<object>(reply);
        }

        // A fresh task ID for tasks without one, so retries are idempotent. Only
        // when retries are on: otherwise the server picks the ID as before.
        private string? NewTaskId() => _retry == null ? null : Uuid7.NewString();

        private static string Serialize(object body) => JsonSerializer.Serialize(body, Json.Options);

        private static bool IsAlreadyExistsAfterRetry(Reply reply)
            => reply.EarlierAttemptMayHaveRun && reply.Status == 409 && ToException(reply.Status, reply.Text).IsCode("already_exists");

        // GETs a resource after a lost create response; null if that fails too.
        private async Task<T?> TryGetAsync<T>(string path, CancellationToken ct) where T : class
        {
            try
            {
                var r = await ExecuteAsync(HttpMethod.Get, path, null, RetryClass.Safe, ct).ConfigureAwait(false);
                return r.IsSuccess ? Parse<T>(r) : null;
            }
            catch (Exception e) when (!(e is OperationCanceledException && ct.IsCancellationRequested))
            {
                return null;
            }
        }

        private sealed class Reply
        {
            public Reply(int status, string text, bool earlierAttemptMayHaveRun)
            {
                Status = status;
                Text = text;
                EarlierAttemptMayHaveRun = earlierAttemptMayHaveRun;
            }

            public int Status { get; }
            public string Text { get; }
            // An earlier, failed attempt may have reached pushq (it wasn't refused,
            // a DNS failure or a 429), so it may have done the work: a 409/404 now
            // can be that attempt's doing rather than a real conflict.
            public bool EarlierAttemptMayHaveRun { get; }
            public bool IsSuccess => Status >= 200 && Status < 300;
        }

        // Sends the request, retrying per _retry and cls. Returns the final HTTP
        // response (success or not), or rethrows the last transport exception.
        // trace (optional) records the attempts; singleAttempt disables retries for this call.
        private async Task<Reply> ExecuteAsync(HttpMethod method, string path, string? json, RetryClass cls, CancellationToken ct,
            CallTrace? trace = null, bool singleAttempt = false)
        {
            var clock = Stopwatch.StartNew();
            var mayHaveRun = false;
            var retryOptions = singleAttempt ? null : _retry;
            for (var attempt = 1; ; attempt++)
            {
                if (trace != null)
                {
                    trace.Attempts = attempt;
                    if (attempt == 1) trace.FirstAttemptAt = DateTimeOffset.UtcNow;
                }
                Reply? reply = null;
                ExceptionDispatchInfo? error = null;
                TimeSpan? retryAfter = null;
                bool retryable, notRun;
                try
                {
                    using var req = new HttpRequestMessage(method, _base + path);
                    req.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));
                    if (!string.IsNullOrEmpty(_apiKey))
                        req.Headers.Authorization = new AuthenticationHeaderValue("Bearer", _apiKey);
                    if (json != null)
                        req.Content = new StringContent(json, Encoding.UTF8, "application/json");

                    using var resp = await _http.SendAsync(req, ct).ConfigureAwait(false);
                    var text = resp.Content == null ? "" : await resp.Content.ReadAsStringAsync().ConfigureAwait(false);
                    var status = (int)resp.StatusCode;
                    reply = new Reply(status, text, mayHaveRun);
                    if (reply.IsSuccess) return reply;
                    retryable = RetryPolicy.RetryableStatus(status, cls);
                    notRun = status == 429;
                    if (status == 429 || status == 503)
                        retryAfter = RetryPolicy.RetryAfter(resp.Headers.RetryAfter, DateTimeOffset.UtcNow);
                }
                catch (Exception e) when (RetryPolicy.IsTransport(e, ct))
                {
                    error = ExceptionDispatchInfo.Capture(e);
                    notRun = RetryPolicy.DefinitelyNotSent(e);
                    retryable = cls == RetryClass.Safe || notRun;
                }

                if (trace != null && !notRun) trace.MayHaveApplied = true;
                if (retryable && retryOptions != null)
                {
                    var delay = retryAfter ?? RetryPolicy.Backoff(retryOptions, attempt - 1);
                    if (clock.Elapsed + delay <= retryOptions.MaxElapsed)
                    {
                        mayHaveRun |= !notRun;
                        await Task.Delay(delay, ct).ConfigureAwait(false);
                        continue;
                    }
                }
                error?.Throw();
                return reply!;
            }
        }

        private static T Parse<T>(Reply reply)
        {
            if (!reply.IsSuccess)
                throw ToException(reply.Status, reply.Text);
            if (reply.Status == (int)HttpStatusCode.NoContent || reply.Text.Length == 0)
                return default!;
            return JsonSerializer.Deserialize<T>(reply.Text, Json.Options)!;
        }

        private static PushqException ToException(int status, string text)
        {
            Problem? p = null;
            try
            {
                p = JsonSerializer.Deserialize<Problem>(text, Json.Options);
            }
            catch (JsonException)
            {
                // not problem+json (e.g. a proxy error page)
            }
            var detail = p?.Detail ?? p?.Title ?? (text.Length > 200 ? text.Substring(0, 200) : text);
            return new PushqException(status, p?.Code ?? "internal", detail);
        }

        /// <summary>Disposes the HttpClient if this client created it.</summary>
        /// <summary>
        /// Stops the fallback flusher (waiting for a record in progress to finish) and disposes
        /// the HttpClient if this client created it.
        /// </summary>
        public void Dispose()
        {
            StopFlusher();
            if (_ownsHttp) _http.Dispose();
        }

        /// <summary>Like <see cref="Dispose"/>, but waits for the fallback flusher asynchronously.</summary>
        public async ValueTask DisposeAsync()
        {
            await StopFlusherAsync().ConfigureAwait(false);
            if (_ownsHttp) _http.Dispose();
        }
    }

    // Converts SDK request types to the snake_case wire format, omitting unset fields.
    internal static class Wire
    {
        internal static string Lower<TEnum>(TEnum value) where TEnum : struct
            => value.ToString()!.ToLowerInvariant();

        internal static Dictionary<string, object?> QueueConfig(QueueConfig cfg, QueueState? state)
        {
            var w = new Dictionary<string, object?>();
            if (state != null) w["state"] = Lower(state.Value);
            if (cfg.RateLimits != null) w["rate_limits"] = cfg.RateLimits;
            if (cfg.Retry != null) w["retry"] = cfg.Retry;
            if (cfg.Target != null)
            {
                var t = new Dictionary<string, object?>();
                if (cfg.Target.BaseUrl != null) t["base_url"] = cfg.Target.BaseUrl;
                if (cfg.Target.Method != null) t["method"] = cfg.Target.Method;
                if (cfg.Target.Headers != null) t["headers"] = cfg.Target.Headers;
                if (cfg.Target.SigningSecret != null) t["signing_secret"] = cfg.Target.SigningSecret;
                w["target"] = t;
            }
            if (cfg.DeadLetterQueue != null) w["dead_letter_queue"] = cfg.DeadLetterQueue;
            return w;
        }

        // A JSON null that survives the WhenWritingNull option: a boxed JsonElement is
        // never null itself, so "rate_limit_override": null is always written.
        private static readonly JsonElement JsonNull = ParseNull();

        private static JsonElement ParseNull()
        {
            using var doc = JsonDocument.Parse("null");
            return doc.RootElement.Clone();
        }

        internal static Dictionary<string, object?> QueuePatch(QueuePatch p)
        {
            if (p.ClearRateLimitOverride && p.RateLimitOverride != null)
                throw new ArgumentException("pushq: set RateLimitOverride or ClearRateLimitOverride, not both");
            var w = QueueConfig(p, p.State);
            if (p.ClearRateLimitOverride)
            {
                w["rate_limit_override"] = JsonNull;
            }
            else if (p.RateLimitOverride != null)
            {
                var o = p.RateLimitOverride;
                var ow = new Dictionary<string, object?>();
                if (o.MaxDispatchesPerSecond != null) ow["max_dispatches_per_second"] = o.MaxDispatchesPerSecond.Value;
                if (o.MaxDispatchesPerHour != null) ow["max_dispatches_per_hour"] = o.MaxDispatchesPerHour.Value;
                if (o.MaxBurstSize != null) ow["max_burst_size"] = o.MaxBurstSize.Value;
                if (o.ExpiresInSeconds != null) ow["expires_in_seconds"] = o.ExpiresInSeconds.Value;
                if (o.ExpiresAt != null) ow["expires_at"] = Timestamp(o.ExpiresAt.Value);
                w["rate_limit_override"] = ow;
            }
            return w;
        }

        internal static string Timestamp(DateTimeOffset t)
            => t.ToUniversalTime().ToString("yyyy-MM-dd'T'HH:mm:ss.fffffff'Z'", CultureInfo.InvariantCulture);

        internal static readonly JsonSerializerOptions DefaultBodyOptions = new JsonSerializerOptions();

        // generatedId is used when t has no TaskId (null: send none, as before).
        internal static Dictionary<string, object?> TaskCreate(TaskCreate t, JsonSerializerOptions bodyOptions, string? generatedId = null)
        {
            if (t == null) throw new ArgumentNullException(nameof(t));
            if (t.Body != null && t.JsonBody != null)
                throw new ArgumentException("pushq: set Body or JsonBody, not both");
            if (t.Url != null && t.Path != null)
                throw new ArgumentException("pushq: set Url or Path, not both");
            if (t.ScheduleTime != null && t.Delay != null)
                throw new ArgumentException("pushq: set ScheduleTime or Delay, not both");
            if (t.ExpiresAt != null && t.ExpireAfter != null)
                throw new ArgumentException("pushq: set ExpiresAt or ExpireAfter, not both");

            var w = new Dictionary<string, object?>();
            if (!string.IsNullOrEmpty(t.TaskId)) w["task_id"] = t.TaskId;
            else if (generatedId != null) w["task_id"] = generatedId;
            else if (t.TaskId != null) w["task_id"] = t.TaskId;
            if (t.Url != null) w["url"] = t.Url;
            if (t.Path != null) w["path"] = t.Path;
            if (t.Method != null) w["method"] = t.Method;
            if (t.Headers != null) w["headers"] = t.Headers;
            if (t.Body != null) w["body_base64"] = Convert.ToBase64String(t.Body);
            // Serialized on its own, with its runtime type, so the SDK's wire
            // settings (nulls dropped, enum naming) never change the body.
            if (t.JsonBody != null) w["json_body"] = JsonSerializer.SerializeToElement(t.JsonBody, t.JsonBody.GetType(), bodyOptions);
            if (t.ScheduleTime != null) w["schedule_time"] = Timestamp(t.ScheduleTime.Value);
            if (t.Delay != null) w["delay_seconds"] = t.Delay.Value.TotalSeconds;
            if (t.DispatchDeadline != null) w["dispatch_deadline_seconds"] = t.DispatchDeadline.Value.TotalSeconds;
            if (t.ExpiresAt != null) w["expires_at"] = Timestamp(t.ExpiresAt.Value);
            if (t.ExpireAfter != null) w["expire_after_seconds"] = t.ExpireAfter.Value.TotalSeconds;
            if (t.Retry != null) w["retry"] = t.Retry;
            if (t.CreateQueue != null) w["create_queue"] = QueueConfig(t.CreateQueue, null);
            return w;
        }
    }
}

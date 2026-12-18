# pushq .NET SDK

Official .NET client for [pushq](https://github.com/blissfulrays/pushq), a
self-hosted HTTP push task queue (an open-source alternative to Google Cloud
Tasks). Tasks are delivered to your endpoints as HTTP requests with per-queue
rate limits, concurrency caps, and Cloud Tasks-compatible retries.

- Targets **netstandard2.0** (.NET Framework 4.6.2+, .NET Core, .NET 5–10) and
  **net10.0**. Async throughout, with `CancellationToken` on every call.
- One dependency on older frameworks (`System.Text.Json`), none on .NET 10.
- Works with `IHttpClientFactory`: pass your own `HttpClient`.
- Errors surface as `PushqException` with the server's problem+json `Code`,
  `Status` and `Detail`.
- Retries failures caused by pushq or the network automatically, without
  ever enqueuing a task twice (see [Retries](#retries)).
- Optional fallback store: tasks that can't be sent while pushq is down are
  kept on disk or in S3 and sent later (see [Fallback store](#fallback-store)).
- `Webhooks` verifies deliveries signed with a queue's signing secret
  (Standard Webhooks, constant-time). Every failure, including a malformed
  `whsec_` secret, is a `WebhookVerificationException`.

## Install

```bash
dotnet add package Pushq
```

## Quickstart

```csharp
using Pushq;

// Hosted API (https://api.pushqueue.dev) by default. Self-hosting? Pass your
// server first, e.g. new PushqClient("http://localhost:8080", apiKey: ...),
// and omit the key against `pushq dev`.
using var pushq = new PushqClient(
    apiKey: Environment.GetEnvironmentVariable("PUSHQ_API_KEY"));

// Create or update a queue (idempotent; never changes its run state).
await pushq.UpsertQueueAsync("emails", new QueueConfig
{
    RateLimits = new RateLimits { MaxDispatchesPerSecond = 50, MaxConcurrentDispatches = 10 },
    Retry = new RetryConfig { MaxAttempts = 8, MinBackoffSeconds = 1, MaxBackoffSeconds = 300 },
    Target = new Target
    {
        BaseUrl = "https://api.example.com",       // resolves tasks that use Path
        Headers = new Dictionary<string, string> { ["Authorization"] = "Bearer worker-token" },
        SigningSecret = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw", // sign deliveries
    },
});

// Enqueue a task: POST https://api.example.com/send in 5 minutes.
PushqTask task = await pushq.CreateTaskAsync("emails", new TaskCreate
{
    TaskId = "welcome-user-42",                    // optional: deduplicates retries of this call
    Path = "/send",
    JsonBody = new { to = "user@example.com", template = "welcome" }, // or your own class/record
    Delay = TimeSpan.FromMinutes(5),
    // CreateQueue = new QueueConfig { ... },      // create the queue if missing
});
```

`JsonBody` is serialized with its runtime type using System.Text.Json
defaults (attributes honoured, nulls kept). To use your app's settings, set
`JsonBodySerializerOptions` on `PushqClientOptions`, e.g.
`new JsonSerializerOptions(JsonSerializerDefaults.Web)` for camelCase.

### Queues in folders

Queue names can contain `/` to group queues: `user/instagram` is the queue
`instagram` in the folder `user`. The SDK encodes the name for you.

```csharp
await pushq.UpsertQueueAsync("user/instagram", new QueueConfig { Target = new Target { BaseUrl = "https://ig.example.com" } });
var inFolder = await pushq.ListQueuesAsync(new ListQueuesOptions { NamePrefix = "user/" });

// Only paused queues, each with its number of unfinished tasks.
var paused = await pushq.ListQueuesAsync(new ListQueuesOptions { State = QueueState.Paused, TaskCounts = true });
foreach (var pq in paused.Items) Console.WriteLine($"{pq.Name}: {pq.TaskCount}");

// How many queues are running, paused and disabled (optionally in one folder).
QueueCounts counts = await pushq.CountQueuesAsync("user/");
Console.WriteLine($"{counts.Running}/{counts.Total} running");
```

### Rate-limited downstream APIs

When the API you call answers `429`/`503` with `Retry-After`, the queue stops
new deliveries for a while (a cooldown) and retries the same task when it
ends. Let long cooldowns through and keep them from using up attempts:

```csharp
await pushq.UpsertQueueAsync("instagram/1784/private_replies", new QueueConfig
{
    RateLimits = new RateLimits { MaxDispatchesPerHour = 500, MinDispatchesPerHour = 50 },
    Retry = new RetryConfig { MaxCooldownSeconds = 3600, RetryAfterCountsAsAttempt = false },
    Target = new Target { BaseUrl = "https://api.example.com" },
});

// Slow a queue down for 6 hours, then go back to its base rate…
await pushq.PatchQueueAsync("instagram/1784/private_replies", new QueuePatch
{
    RateLimitOverride = new RateLimitOverride { MaxDispatchesPerHour = 250, ExpiresInSeconds = 21600 },
});
// …or clear the override now (leaving RateLimitOverride null changes nothing).
await pushq.PatchQueueAsync("instagram/1784/private_replies", new QueuePatch { ClearRateLimitOverride = true });

Queue q = await pushq.GetQueueAsync("instagram/1784/private_replies");
Console.WriteLine($"{q.CooldownUntil} {q.EffectiveRateLimits?.MaxDispatchesPerHour}");
await pushq.ResumeQueueAsync("instagram/1784/private_replies"); // also ends a cooldown early
```

Your handler can also halve the rate itself by adding `Pushq-Rate-Factor: 0.5`
to its 429/503 response.

### Expiring tasks

A task that hasn't started a delivery by its expiry is never delivered: it
goes to the dead-letter queue (reason `expired`) or ends in state
`TaskState.Expired`.

```csharp
await pushq.CreateTaskAsync("instagram/1784/private_replies", new TaskCreate
{
    Path = "/reply", JsonBody = new { comment_id = "c1" },
    ExpireAfter = TimeSpan.FromDays(7),            // or ExpiresAt = DateTimeOffset; batch items take the same
});
```

### More operations

```csharp
// Enqueue up to 500 at once; each item succeeds or fails on its own.
IReadOnlyList<BatchResult> results = await pushq.CreateTasksAsync("emails", tasks);

// Page through failed tasks.
string? token = null;
do
{
    var page = await pushq.ListTasksAsync("emails", new ListTasksOptions { State = TaskState.Failed, PageToken = token });
    foreach (var t in page.Items) Console.WriteLine($"{t.Id}: {t.LastAttempt?.Error}");
    token = page.NextPageToken;
} while (token != null);

await pushq.RunTaskAsync("emails", "welcome-user-42");   // dispatch now
await pushq.PauseQueueAsync("emails");
await pushq.ResumeQueueAsync("emails");
QueueStats stats = await pushq.GetQueueStatsAsync("emails");
IReadOnlyList<Attempt> attempts = await pushq.ListAttemptsAsync("emails", "welcome-user-42");
```

### Errors

```csharp
try
{
    await pushq.CreateTaskAsync("emails", new TaskCreate { TaskId = "welcome-user-42", Path = "/send" });
}
catch (PushqException e) when (e.IsCode("already_exists"))
{
    // Already enqueued: safe to ignore.
}
```

Setting both fields of a pair (`Body`/`JsonBody`, `Url`/`Path`,
`ScheduleTime`/`Delay`, `ExpiresAt`/`ExpireAfter`) throws `ArgumentException`
before anything is sent.

### Retries

The client retries calls that fail because of pushq or the network, so a
deploy or a brief outage doesn't surface as an error in your app:

- connection errors (refused, reset, DNS, TLS) and per-attempt timeouts;
- `502`, `503` and `504`, and `500` on calls that are safe to repeat;
- `429`, waiting for `Retry-After` when the server sends one.

Other `4xx` responses are never retried. Waits use exponential backoff with
full jitter (up to 0.5s, 1s, 2s, … capped at 10s), and a call gives up when
the next attempt would start more than 30 seconds after the first. It then
throws the last error, exactly as it would have without retries. Cancelling
the `CancellationToken` stops retrying at once.

Retrying never enqueues a task twice. `CreateTaskAsync` and
`CreateTasksAsync` give every task without a `TaskId` a fresh UUIDv7 before
the first attempt (your `TaskCreate` is not modified; the ID is on the
returned task) and send the same ID on every attempt. If an attempt whose
response was lost had already created the task, the retry gets
`already_exists` and the client returns the existing task instead.
`CreateQueueAsync` does the same for queues, and a delete that finds the
resource already gone after a failed attempt succeeds.

`PurgeQueueAsync` and `RunTaskAsync` are not idempotent, so they are retried
only when the request can't have reached pushq (connection refused, DNS
failure) or got a `429`.

Tune or turn off retries for the whole client (there is no per-call
setting):

```csharp
using var pushq = new PushqClient(new PushqClientOptions
{
    ApiKey = apiKey,
    Retry = new RetryOptions
    {
        MaxElapsed = TimeSpan.FromSeconds(10),       // total budget per call; TimeSpan.Zero disables
        InitialDelay = TimeSpan.FromMilliseconds(200),
        MaxDelay = TimeSpan.FromSeconds(5),
    },
    // Retry = RetryOptions.None,                  // one attempt per call, as before
});
```

`Timeout` (or your own `HttpClient`'s timeout) applies to each attempt.

### Fallback store

Retries cover short blips. For longer outages, turn on a fallback store and
call `EnqueueAsync` instead of `CreateTaskAsync`: when pushq is unreachable or
failing (connection errors, timeouts, `429`, `500`, `502`, `503`, `504`, after
the retries above), the task is saved in the store and the client sends it
later. Client errors (`400`, `401`, `404`, `409`, …), invalid arguments and
cancellation are never saved; they throw exactly like `CreateTaskAsync`.

```csharp
using var pushq = new PushqClient(new PushqClientOptions
{
    ApiKey = apiKey,
    Fallback = new FallbackOptions
    {
        Store = new DirectoryStore("/var/lib/myapp/pushq-fallback"),
        OnDropped = (info, reason, error) => logger.LogWarning("pushq task {Id} dropped: {Reason}", info.TaskId, reason),
        OnError = e => logger.LogError(e, "pushq fallback store"),
    },
});

EnqueueResult r = await pushq.EnqueueAsync("emails", new TaskCreate { Path = "/send", JsonBody = new { to = "a@example.com" } });
if (r.Status == EnqueueStatus.Deferred)
    logger.LogInformation("pushq unavailable ({Error}); task {Id} will be sent later", r.Error!.Message, r.TaskId);
```

- `EnqueueAsync` returns `Created` (with the task) or `Deferred` (with the
  task ID and the error that caused it). Every task gets an ID before the first
  attempt (a UUIDv7 unless you set `TaskId`, even with retries off), so a later
  replay can never create a duplicate. A `Delay`/`ExpireAfter` is saved as an
  absolute `schedule_time`/`expires_at` measured from the first attempt, so a
  late replay keeps your intent.
- `EnqueueTasksAsync` does the same for batches: if the whole request fails,
  every item is saved (all or nothing); items pushq answers with an `internal`
  error are saved too; other per-item errors come back as `Failed`.
- If the store can't save the task (for example `StoreFullException`),
  `EnqueueAsync` throws the original pushq error, with the store error in
  `e.Data["pushq.fallback_store_error"]` and passed to `OnError`.
- Without a fallback store, `EnqueueAsync` is `CreateTaskAsync` returning a
  `Created` result.

**Sending saved tasks.** A background flusher runs a pass at startup, about a
second after a deferral (then backing off 1s, 2s, 4s, … while pushq is still
down) and every `PollInterval` (60s; `TimeSpan.Zero` disables the idle poll).
Each pass sends records one at a time with a single attempt and stops at the
first failure caused by pushq. `401`/`403` keep the record and stop (a
configuration problem; reported to `OnError`); other client errors drop it
(`OnDropped` with `"rejected: <code>"`, e.g. `"rejected: invalid_argument"`).
A record that may already have reached pushq and is older than
`DedupCheckAfter` (50 minutes) is looked up first, so it isn't created again
after pushq's dedup window. `AutoFlush = false` turns the background flusher
off. `Dispose`/`DisposeAsync` (or `StopFlusherAsync`, which keeps the client
usable) stops it, waiting for a record in progress.

**Short-lived processes** (CLI tools, jobs, functions) should call
`await pushq.FlushAsync()` before exiting; it returns a `FlushReport`
(`Delivered`, `Dropped`, `Remaining`, `Errors`). `PendingCountAsync()` counts
saved records.

**Retention.** Records older than `MaxAge` (24 hours) are dropped
(`OnDropped` with `"max_age"`), as are tasks past their `ExpiresAt`
(`"expired"`). Nothing is dropped because pushq was unreachable.

**Where to keep records.** `DirectoryStore(path, maxRecords: 10000, maxBytes: 100 MiB)`
writes one file per task (atomically, mode `0600`, in a `0700` directory)
and suits servers and VMs with a persistent disk. On serverless platforms or
containers with ephemeral disks, use S3 (below) or your own `IFallbackStore`.

```bash
dotnet add package Pushq.S3
```

```csharp
using Amazon.S3;
using Pushq.S3;

var store = new S3Store(new AmazonS3Client(), "my-bucket", new S3StoreOptions
{
    Prefix = "pushq/",                // default
    ServerSideEncryption = "aws:kms", // or "AES256"; KmsKeyId = "alias/…" for your own key
    // MaxRecords = 10000,            // default unlimited
});
```

`new S3Store("my-bucket")` builds a client from the standard AWS credential
and region chain. Records live at `<prefix>pending/<key>.json` and claim locks
at `<prefix>locks/<key>.lock`; claims use S3 conditional writes. The IAM
policy needs:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    { "Effect": "Allow", "Action": ["s3:PutObject", "s3:GetObject", "s3:DeleteObject"],
      "Resource": "arn:aws:s3:::my-bucket/pushq/*" },
    { "Effect": "Allow", "Action": "s3:ListBucket", "Resource": "arn:aws:s3:::my-bucket",
      "Condition": { "StringLike": { "s3:prefix": "pushq/*" } } }
  ]
}
```

**Sharing a store.** Several processes, and clients written in any pushq SDK
(the record format is shared), can use one directory or bucket prefix. Claims
keep two clients from sending the same record at once, and pushq's task-ID
dedup makes a rare double send harmless. Each client only sends records saved
for its own base URL.

**Security.** Records contain task bodies, headers and any `CreateQueue`
config, including signing secrets (never your API key). Keep the directory
private (it is created `0700`) and use server-side encryption on S3.

### With IHttpClientFactory

```csharp
builder.Services.AddHttpClient("pushq");
builder.Services.AddSingleton(sp => new PushqClient(new PushqClientOptions
{
    BaseUrl = builder.Configuration["Pushq:Url"] ?? PushqClient.DefaultBaseUrl,
    ApiKey = builder.Configuration["Pushq:ApiKey"],
    HttpClient = sp.GetRequiredService<IHttpClientFactory>().CreateClient("pushq"),
}));
```

## Verifying deliveries

When a queue has a signing secret, every delivery carries Standard Webhooks
headers. Verify them against the **raw** body before trusting it:

```csharp
app.MapPost("/send", async (HttpRequest req) =>
{
    using var ms = new MemoryStream();
    await req.Body.CopyToAsync(ms);
    try
    {
        // Returns "queue/task_id": stable across retries, so use it as an idempotency key.
        string id = Webhooks.VerifySignature(signingSecret, name => req.Headers[name].FirstOrDefault(), ms.ToArray());
        // ... handle the task ...
        return Results.Ok();
    }
    catch (WebhookVerificationException)
    {
        return Results.Unauthorized();
    }
});
```

Respond with any 2xx to mark the task done. Any other status (or a timeout)
schedules a retry; `429`/`503` with `Retry-After` slow the whole queue down.

## Development

```bash
dotnet test tests/Pushq.Tests                       # unit tests
PUSHQ_BIN=/path/to/pushq dotnet test tests/Pushq.Tests  # + integration tests against a real server
# + S3 fallback store tests against an S3 emulator (moto: pip install 'moto[server]'; moto_server -p 5000)
PUSHQ_BIN=/path/to/pushq PUSHQ_S3_ENDPOINT=http://127.0.0.1:5000 dotnet test tests/Pushq.Tests
```

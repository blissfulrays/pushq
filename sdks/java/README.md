# pushq Java SDK

Official Java client for [pushq](https://github.com/blissfulrays/pushq), a self-hosted
HTTP push task queue (an open-source alternative to GCP Cloud Tasks). Tasks are
delivered to your endpoints as HTTP requests with per-queue rate limits,
concurrency caps, and Cloud Tasks-compatible retry semantics.

- Java 11+, synchronous, thread-safe.
- One runtime dependency (Jackson); HTTP via the JDK's `java.net.http.HttpClient`.
- Errors surface as unchecked `PushqException` with the server's RFC 9457
  problem+json `code` and `detail`.
- Failed requests that are pushq's or the network's fault are retried
  automatically, without ever creating a task twice (see [Retries](#retries)).
- Optional [fallback store](#fallback-store): `enqueue` saves tasks while
  pushq is down and sends them later.
- `Webhooks` implements Standard Webhooks signing and verification for
  deliveries signed with a queue `signing_secret`.

## Install

```xml
<dependency>
  <groupId>io.github.blissfulrays</groupId>
  <artifactId>pushq</artifactId>
  <version>1.0.0-SNAPSHOT</version>
</dependency>
```

## Quickstart

### Create the client

```java
import io.pushq.*;
import java.time.Duration;

Pushq client = Pushq.builder()
    .apiKey(System.getenv("PUSHQ_API_KEY"))
    // Defaults to the hosted API (https://api.pushqueue.dev). Self-hosting?
    // .baseUrl("http://localhost:8080")
    // and omit the key against an unauthenticated dev server.
    .timeout(Duration.ofSeconds(10))     // per attempt
    // .retry(RetryPolicy.builder().maxElapsed(Duration.ofSeconds(10)).build())
    // .noRetry()                         // one attempt per call
    // .httpClient(myHttpClient)          // your own java.net.http.HttpClient
    .build();
```

`httpClient(...)` lets you bring a client with your own proxy, SSL context or
executor; its connect timeout and redirect policy apply, and `timeout` is still
set on every request.

### Upsert a queue with rate limits

`upsertQueue` is idempotent (`PUT`): it creates the queue or replaces its
configuration, and never changes the queue's run state.

```java
Queue queue = client.upsertQueue("emails", QueueConfig.builder()
    .rateLimits(RateLimits.builder()
        .maxDispatchesPerSecond(50)
        .maxConcurrentDispatches(10)
        .build())
    .retry(RetryConfig.builder()
        .maxAttempts(8)
        .minBackoffSeconds(1)
        .maxBackoffSeconds(300)
        .build())
    .target(Target.builder()
        .baseUrl("https://api.example.com")          // resolves tasks that use .path(...)
        .header("Authorization", "Bearer worker-token")
        .signingSecret("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw") // sign deliveries
        .build())
    .deadLetterQueue("emails-dead")
    .build());

System.out.println(queue.getName() + " is " + queue.getState());
```

### Enqueue a task with a delay and a task ID

A client-chosen `taskId` deduplicates: a second create with the same ID gets a
409 `already_exists`. Without one, the client generates a UUIDv7 (returned in
`task.getId()`) so that [retries](#retries) stay idempotent.

```java
Task task = client.createTask("emails", TaskCreate.builder()
    .taskId("welcome-user-9182")            // dedup key
    .path("/hooks/send-welcome")            // resolved against the queue's target.base_url
    .jsonBody(new SendWelcome(9182))        // any POJO/record/Map, serialized with Jackson; or .jsonBody(obj, yourMapper)
    .delaySeconds(30)                       // or .scheduleTime(Instant)
    .retry(RetryConfig.builder().maxAttempts(5).build()) // per-task override
    // .createQueue(QueueConfig.builder()...build())      // create the queue if missing
    .build());

System.out.println("enqueued " + task.getId() + ", runs at " + task.getScheduleTime());
```

Batch enqueue (up to 500, non-atomic, per-item results):

```java
List<BatchResult> results = client.createTasks("emails", List.of(
    TaskCreate.builder().taskId("a").path("/hooks/a").build(),
    TaskCreate.builder().taskId("b").path("/hooks/b").build()));
for (BatchResult r : results) {
    if (!r.isSuccess()) {
        System.err.println("item " + r.getIndex() + " failed: " + r.getError().getCode());
    }
}
```

### Rate-limited downstream APIs

When the API you call answers `429`/`503` with `Retry-After`, the queue stops
new deliveries for a while (a cooldown) and retries the same task when it
ends. Let long cooldowns through and keep them from using up attempts:

```java
client.upsertQueue("instagram-replies", QueueConfig.builder()
    .rateLimits(RateLimits.builder()
        .maxDispatchesPerHour(500)
        .minDispatchesPerHour(50)
        .build())
    .retry(RetryConfig.builder()
        .maxCooldownSeconds(3600)
        .retryAfterCountsAsAttempt(false)
        .build())
    .target(Target.builder().baseUrl("https://api.example.com").build())
    .build());

// Slow a queue down for 6 hours, then go back to its base rate...
client.patchQueue("instagram-replies", QueuePatch.builder()
    .rateLimitOverride(RateLimitOverride.builder()
        .maxDispatchesPerHour(250)
        .expiresInSeconds(21600)
        .build())
    .build());
// ...or clear the override now (sent as null; a patch without it changes nothing).
client.patchQueue("instagram-replies", QueuePatch.builder().clearRateLimitOverride().build());

Queue q = client.getQueue("instagram-replies");
System.out.println(q.getCooldownUntil() + " " + q.getEffectiveRateLimits().getMaxDispatchesPerHour());
client.resumeQueue("instagram-replies"); // also ends a cooldown early
```

Your handler can also halve the rate itself by adding `Pushq-Rate-Factor: 0.5`
to its 429/503 response.

### Expiring tasks

A task that hasn't started a delivery by its expiry is never delivered: it
goes to the dead-letter queue (reason `expired`) or ends in state `expired`.

```java
client.createTask("instagram-replies", TaskCreate.builder()
    .path("/reply")
    .jsonBody(Map.of("comment_id", "c1"))
    .expireAfterSeconds(7 * 86400)   // or .expiresAt(Instant); batch items take the same options
    .build());
```

### Verify a webhook signature

Deliveries from queues with a `signing_secret` carry the
[Standard Webhooks](https://www.standardwebhooks.com/) headers `webhook-id`,
`webhook-timestamp`, and `webhook-signature`. Verify against the **raw** request
body before parsing it.

`Webhooks.verify(payload, headers, secret)` takes any header `Map` whose values
are a `String` or a collection of strings (`Map<String, String>`,
`Map<String, List<String>>`, Spring's `HttpHeaders`, the JDK's
`HttpHeaders.map()`, ...), matches names case-insensitively, allows 5 minutes
of clock skew (`Webhooks.DEFAULT_TOLERANCE`) and returns the message id
(`webhook-id`), handy for de-duplicating deliveries. Pass a `Duration` as a
fourth argument for another tolerance; zero or negative disables the timestamp
check. Anything wrong, including a malformed `whsec_` secret, throws
`WebhookVerificationException`.

Servlet:

```java
@Override
protected void doPost(HttpServletRequest req, HttpServletResponse resp) throws IOException {
    byte[] payload = req.getInputStream().readAllBytes();
    Map<String, String> headers = new HashMap<>();
    for (String name : List.of("webhook-id", "webhook-timestamp", "webhook-signature")) {
        headers.put(name, req.getHeader(name));
    }
    try {
        Webhooks.verify(payload, headers, System.getenv("PUSHQ_SIGNING_SECRET")); // whsec_...
    } catch (WebhookVerificationException e) {
        resp.sendError(401);
        return;
    }
    // trusted: handle the task delivery, then 2xx to ack
    resp.setStatus(200);
}
```

Spring:

```java
@PostMapping("/hooks/send-welcome")
public ResponseEntity<Void> handle(@RequestBody byte[] payload, @RequestHeader HttpHeaders headers) {
    try {
        Webhooks.verify(payload, headers, secret);
    } catch (WebhookVerificationException e) {
        return ResponseEntity.status(HttpStatus.UNAUTHORIZED).build();
    }
    // process payload...
    return ResponseEntity.ok().build();
}
```

The older `Webhooks.verifySignature(secret, msgId, timestamp, payload,
signatureHeader, toleranceSeconds)` still works but is deprecated.

`Webhooks.sign(secret, msgId, timestampSeconds, payload)` produces the matching
`v1,<base64>` entry if you need to generate signatures (e.g. in tests).

## Error handling

Every non-2xx response throws `PushqException` (a `RuntimeException`):

```java
try {
    client.createTask("emails", TaskCreate.builder().taskId("welcome-user-9182").path("/x").build());
} catch (PushqException e) {
    if (e.isCode("already_exists")) {
        // duplicate task id -- already enqueued, safe to ignore
    } else {
        System.err.println("HTTP " + e.getStatus() + " " + e.getCode() + ": " + e.getDetail());
        throw e;
    }
}
```

Codes: `already_exists`, `not_found`, `failed_precondition`, `invalid_argument`,
`unauthenticated`, `permission_denied`, `payload_too_large`, `internal`.
An error body that isn't problem+json (from a proxy or load balancer) gets code
`internal`. Transport failures throw `PushqException` with `getStatus() == 0`
and a `null` code. Errors are thrown only after [retries](#retries) give up.

`TaskCreate.builder()...build()` throws `IllegalStateException` before anything
is sent if you set both of `url`/`path`, `body`/`jsonBody`,
`scheduleTime`/`delaySeconds` or `expiresAt`/`expireAfterSeconds`.

## Retries

The client retries failures that are pushq's or the network's fault, on by
default:

- connection refused or reset, DNS and TLS failures, and timed-out attempts;
- HTTP 502, 503 and 504;
- HTTP 500 on calls that are safe to repeat (reads, `upsertQueue`,
  `patchQueue`, pause/resume, deletes, and the creates below);
- HTTP 429, waiting for `Retry-After` when the server sends it (if that wait
  doesn't fit in the remaining budget, the 429 is thrown straight away).

Other 4xx errors are never retried. Waits use exponential backoff with full
jitter (a random delay up to 0.5s, 1s, 2s, ... capped at 10s), and a call gives
up once the next wait would take it past 30 seconds in total. It then throws
the last error, exactly as it would without retries. Interrupting the calling
thread stops at once (`PushqException` caused by `InterruptedException`, with
the interrupt flag set).

Retried creates never enqueue twice. A task without a `taskId` gets a
client-generated UUIDv7 before the first attempt, and every attempt sends the
same ID; your `TaskCreate` is not modified. If an attempt that may have
reached the server failed (say the response was lost) and the retry gets 409
`already_exists`, the client fetches and returns the task the earlier attempt
created. `createTasks` does the same per item, `createQueue` returns the
existing queue, and `deleteTask`/`deleteQueue` treat a 404 on such a retry as
success.

`purgeQueue` and `runTask` are retried only when the request never reached
pushq (connection refused, DNS failure) or got 429, since repeating them could
purge tasks created in between or run a task twice.

```java
Pushq client = Pushq.builder()
    .retry(RetryPolicy.builder()
        .maxElapsed(Duration.ofSeconds(10))   // total budget; Duration.ZERO disables
        .initialDelay(Duration.ofMillis(200))
        .maxDelay(Duration.ofSeconds(2))
        .build())
    .build();

Pushq once = Pushq.builder().noRetry().build(); // or .retry(RetryPolicy.NONE)
```

Retries are configured per client; to make a single call without them, use a
second client built with `.noRetry()`. A client without retries sends tasks
without an ID as-is, so the server assigns their IDs.

## Fallback store

Retries cover short blips. For longer outages you can opt in to a fallback
store: `enqueue` works like `createTask`, but when the task can't be created
because pushq is unreachable or failing (connection error or timeout, 429,
500, 502, 503 or 504 after the retries above), it saves the task and returns
`DEFERRED` instead of throwing. The client sends saved tasks later. Client
errors (400, 401, 403, 404, 409, invalid input) and interruption are thrown
as usual and never saved.

```java
Pushq client = Pushq.builder()
    .apiKey(System.getenv("PUSHQ_API_KEY"))
    .fallback(Fallback.builder(new DirectoryStore(Paths.get("/var/lib/myapp/pushq")))
        // .maxAge(Duration.ofHours(24))         // drop older records (default 24h)
        // .pollInterval(Duration.ofSeconds(60)) // idle check; ZERO = no idle polling
        // .autoFlush(false)                     // no background thread; call flush()
        .onDeferred((info, err) -> log.warn("pushq down, saved {}", info.getTaskId()))
        .onDropped((info, reason, err) -> log.error("dropped {}: {}", info.getTaskId(), reason))
        .onError(err -> log.error("pushq fallback", err))
        .build())
    .build();

EnqueueResult r = client.enqueue("emails", task);
if (r.isDeferred()) {
    // saved; r.getTaskId() is the ID it will have, r.getError() why it was deferred
}
List<EnqueueResult> rs = client.enqueueTasks("emails", tasks); // CREATED / DEFERRED / ERROR per item
```

Use `createTask` where the caller must know the task exists right now (for
example to show its state), and `enqueue` where "it will be created" is
enough. Every task `enqueue` handles gets an ID (a UUIDv7 unless you set one)
even with retries disabled, so sending it later never creates it twice. A
relative `delaySeconds`/`expireAfterSeconds` is saved as the absolute time it
meant when `enqueue` was called.

If saving fails (disk error, store full) `enqueue` throws the original
`PushqException` with the store error attached as suppressed. For
`enqueueTasks`, an exception means nothing was saved.

**Sending saved tasks.** A background daemon thread sends them: when the
client is built (recovering what an earlier process saved), about a second
after a deferral (then backing off 1s, 2s, 4s, ... up to the poll interval
while pushq is still down), and every poll interval. It never keeps the JVM
alive. `client.flush()` runs a pass on demand and returns a `FlushReport`
(delivered, dropped, remaining, errors); `client.pendingCount()` counts saved
tasks. `client.close()` stops the background thread (`Pushq` is
`AutoCloseable`). **Short-lived processes** (CLIs, batch jobs) should call
`flush()` before exiting, as the background thread dies with the JVM.

A pass sends each record once. Created, or already there (an earlier attempt
got through) means delivered; 429/5xx/connection errors stop the pass until
later; 401/403 keep the record and report `onError`; any other 4xx drops it
(`onDropped` reason `rejected: <code>`).

**Retention.** Records older than `maxAge` (default 24 hours) are dropped
(reason `max_age`), as are tasks whose `expiresAt` has passed (`expired`).
Hook `onDropped` to log or alert. A record that may already have reached pushq
is looked up before being re-sent once it is older than `dedupCheckAfter`
(default 50 minutes), because pushq only remembers task IDs for a while.

### DirectoryStore

`new DirectoryStore(path)` keeps one JSON file per task in a local directory
(created with mode 0700; files are 0600 and written atomically). Limits default
to 10,000 records and 100 MiB (`new DirectoryStore(path, maxRecords,
maxBytes)`); beyond them `enqueue` throws. Don't use it on serverless
platforms or containers whose disk doesn't outlive them: use `S3Store` or your
own store there.

### S3Store

`io.pushq.s3.S3Store` needs the AWS SDK, which the pushq artifact declares
optional, so add it yourself (2.29.20 or later):

```xml
<dependency>
  <groupId>software.amazon.awssdk</groupId>
  <artifactId>s3</artifactId>
  <version>2.58.0</version>
</dependency>
```

```java
S3Store store = S3Store.builder()
    .bucket("my-bucket")
    .prefix("pushq/")        // default; records at pushq/pending/, locks at pushq/locks/
    .client(myS3Client)      // default S3Client.create(): standard credential/region chain
    .sse("aws:kms")          // or "AES256"; default none
    .kmsKeyId("alias/pushq") // optional, with aws:kms
    // .maxRecords(10_000)   // default unlimited
    .build();
```

IAM policy for the client:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    { "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:GetObject", "s3:DeleteObject"],
      "Resource": "arn:aws:s3:::my-bucket/pushq/*" },
    { "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::my-bucket",
      "Condition": { "StringLike": { "s3:prefix": "pushq/*" } } }
  ]
}
```

Locks use S3 conditional writes. On an S3-compatible service without them the
store falls back to plain writes; pushq's task-ID dedup then still keeps a
task from being created twice.

### Sharing a store, custom stores

Several processes, and clients in pushq's other SDKs, can share one store: the
record format is the same in every language, and a per-record lock keeps two
clients from sending the same record at once. Records are only sent by clients
with the same base URL as the one that saved them. To keep records elsewhere
(a database, Redis), implement `FallbackStore` (`put`, `get`, `list`,
`delete`, `tryClaim`, `release`, all byte-oriented; `FallbackLock` has the
shared lock format).

**Security.** Records contain task bodies and headers, and any `createQueue`
config including signing secrets (never the API key). `DirectoryStore` is
readable only by the owning user; on S3 use server-side encryption and a
tight bucket policy.

## More operations

```java
client.getQueue("emails");
client.patchQueue("emails", QueuePatch.builder().state("paused").build());
client.pauseQueue("emails");                    // POST /v1/queues/emails:pause
client.resumeQueue("emails");
client.purgeQueue("emails");                    // deletes all tasks created up to now
client.queueStats("emails", "welcome-");        // stats scoped to a task-id prefix
client.deleteQueue("emails");                   // admin

QueuePage qp = client.listQueues(ListQueuesParams.builder()
    .namePrefix("em")
    .state("paused")      // running | paused | disabled
    .taskCounts(true)     // fill Queue.getTaskCount() (unfinished tasks)
    .build());
QueueCounts counts = client.countQueues("em");  // GET /v1/queues:count -> total/running/paused/disabled

TaskPage tp = client.listTasks("emails", ListTasksParams.builder()
    .state("failed").pageSize(100).build());
byte[] body = client.getTaskFull("emails", "welcome-user-9182").body(); // decoded body_base64
client.runTask("emails", "welcome-user-9182");     // force immediate dispatch
client.listAttempts("emails", "welcome-user-9182");
client.deleteTask("emails", "welcome-user-9182");
```

## Building from source

```sh
mvn test     # unit tests (no network; stub HTTP server)
mvn package  # builds target/pushq-1.0.0-SNAPSHOT.jar

# also run the end-to-end tests against a real server binary
PUSHQ_BIN=/path/to/pushq mvn test

# and the S3Store tests against an S3 emulator (moto supports conditional writes)
pip install 'moto[server]' && moto_server -p 5000 &
PUSHQ_BIN=/path/to/pushq PUSHQ_S3_ENDPOINT=http://127.0.0.1:5000 mvn test
```

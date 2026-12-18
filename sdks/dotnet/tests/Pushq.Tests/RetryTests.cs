using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace Pushq.Tests;

// Automatic retries against a scripted handler: each request takes the next step.
public class RetryTests
{
    private delegate Task<HttpResponseMessage> Step(HttpRequestMessage req, CancellationToken ct);

    private sealed class Script : HttpMessageHandler
    {
        private readonly Queue<Step> _steps;
        public readonly List<(string Method, string Url, string? Body)> Requests = new();
        public Step? Fallback;

        public Script(params Step[] steps) => _steps = new Queue<Step>(steps);

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage req, CancellationToken ct)
        {
            var body = req.Content == null ? null : await req.Content.ReadAsStringAsync(ct);
            Requests.Add((req.Method.Method, req.RequestUri!.AbsoluteUri, body));
            var step = _steps.Count > 0 ? _steps.Dequeue() : Fallback ?? throw new InvalidOperationException("script exhausted");
            return await step(req, ct);
        }

        public IEnumerable<string?> TaskIds(string method = "POST") => Requests.Where(r => r.Method == method)
            .Select(r => JsonDocument.Parse(r.Body!).RootElement.TryGetProperty("task_id", out var id) ? id.GetString() : null);
    }

    private static Step Respond(int status, string body = "", string? retryAfter = null) => (_, _) =>
    {
        var resp = new HttpResponseMessage((HttpStatusCode)status) { Content = new StringContent(body, Encoding.UTF8, "application/json") };
        if (retryAfter != null) resp.Headers.TryAddWithoutValidation("Retry-After", retryAfter);
        return Task.FromResult(resp);
    };

    private static Step Fail(Func<Exception> e) => (_, _) => Task.FromException<HttpResponseMessage>(e());

    private static HttpRequestException Refused() =>
        new("Connection refused (pushq.test:80)", new SocketException((int)SocketError.ConnectionRefused));

    private static HttpRequestException Reset() =>
        new("An error occurred while sending the request.", new IOException("Connection reset by peer"));

    private static readonly Step Hang = async (_, ct) =>
    {
        await Task.Delay(Timeout.Infinite, ct);
        throw new InvalidOperationException("unreachable");
    };

    private static PushqClient Client(Script h, RetryOptions? retry = null, TimeSpan? timeout = null, bool defaultRetry = false)
    {
        var http = new HttpClient(h);
        if (timeout != null) http.Timeout = timeout.Value;
        return new PushqClient(new PushqClientOptions
        {
            BaseUrl = "http://pushq.test",
            HttpClient = http,
            Retry = defaultRetry ? retry : retry ?? ClientTests.FastRetry,
        });
    }

    private const string TaskJson = @"{""id"":""t1"",""queue"":""q"",""state"":""pending"",""url"":""/x"",""method"":""POST"",
        ""schedule_time"":""2026-01-02T03:04:05Z"",""created_at"":""2026-01-02T03:04:05Z"",
        ""dispatch_deadline_seconds"":600,""dispatch_count"":0,""response_count"":0}";

    private const string QueueJson = @"{""name"":""q"",""state"":""running"",""rate_limits"":{},""retry"":{},""target"":{},
        ""created_at"":""2026-01-02T03:04:05Z"",""updated_at"":""2026-01-02T03:04:06Z""}";

    private static string Problem(int status, string code) =>
        $@"{{""type"":""about:blank"",""title"":""x"",""status"":{status},""code"":""{code}"",""detail"":""{code} detail""}}";

    private static readonly Regex Uuid7 = new("^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$");
    private static readonly Regex ServerTaskId = new("^[A-Za-z0-9_-]{1,500}$");

    [Fact]
    public void DefaultsMatchTheSpec()
    {
        var o = new PushqClientOptions().Retry!;
        Assert.Equal(TimeSpan.FromSeconds(30), o.MaxElapsed);
        Assert.Equal(TimeSpan.FromMilliseconds(500), o.InitialDelay);
        Assert.Equal(TimeSpan.FromSeconds(10), o.MaxDelay);
        Assert.Equal(TimeSpan.Zero, RetryOptions.None.MaxElapsed);
    }

    [Fact]
    public async Task RetryableFailuresThenSuccess()
    {
        var h = new Script(Respond(503), Fail(Reset), Fail(Refused), Respond(502, "<html>"), Respond(504), Respond(500, Problem(500, "internal")), Respond(200, TaskJson));
        var t = await Client(h).GetTaskAsync("q", "t1");
        Assert.Equal("t1", t.Id);
        Assert.Equal(7, h.Requests.Count);
    }

    [Fact]
    public async Task PerAttemptTimeoutIsRetried()
    {
        var h = new Script(Hang, Respond(200, TaskJson));
        var t = await Client(h, timeout: TimeSpan.FromMilliseconds(100)).GetTaskAsync("q", "t1");
        Assert.Equal("t1", t.Id);
        Assert.Equal(2, h.Requests.Count);
    }

    [Fact]
    public async Task OtherClientErrorsAreNotRetried()
    {
        foreach (var (status, code) in new[] { (400, "invalid_argument"), (401, "unauthenticated"), (403, "permission_denied"), (404, "not_found"), (412, "failed_precondition") })
        {
            var h = new Script(Respond(status, Problem(status, code)));
            var ex = await Assert.ThrowsAsync<PushqException>(() => Client(h).GetQueueAsync("q"));
            Assert.Equal(status, ex.Status);
            Assert.True(ex.IsCode(code));
            Assert.Single(h.Requests);
        }
    }

    [Fact]
    public async Task CreateTaskGeneratesOneIdForAllAttemptsWithoutTouchingTheInput()
    {
        var h = new Script(Respond(503), Fail(Reset), Respond(201, TaskJson));
        var input = new TaskCreate { Path = "/x" };
        await Client(h).CreateTaskAsync("q", input);
        Assert.Null(input.TaskId);
        var ids = h.TaskIds().ToList();
        Assert.Equal(3, ids.Count);
        Assert.Single(ids.Distinct());
        Assert.Matches(Uuid7, ids[0]!);
        Assert.Matches(ServerTaskId, ids[0]!);

        // A caller's own ID is sent as is; an empty one counts as missing.
        h = new Script(Respond(503), Respond(201, TaskJson));
        await Client(h).CreateTaskAsync("q", new TaskCreate { TaskId = "mine", Path = "/x" });
        Assert.Equal(new[] { "mine", "mine" }, h.TaskIds());
        h = new Script(Respond(201, TaskJson));
        var empty = new TaskCreate { TaskId = "", Path = "/x" };
        await Client(h).CreateTaskAsync("q", empty);
        Assert.Matches(Uuid7, h.TaskIds().Single()!);
        Assert.Equal("", empty.TaskId);

        // Retries off: the server picks the ID, as before.
        h = new Script(Respond(201, TaskJson));
        await Client(h, RetryOptions.None).CreateTaskAsync("q", new TaskCreate { Path = "/x" });
        Assert.Null(h.TaskIds().Single());
    }

    [Fact]
    public async Task GeneratedIdsAreUuidV7()
    {
        var h = new Script { Fallback = Respond(201, TaskJson) };
        var c = Client(h);
        var before = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        for (var i = 0; i < 50; i++) await c.CreateTaskAsync("q", new TaskCreate { Path = "/x" });
        var after = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var ids = h.TaskIds().ToList();
        Assert.Equal(50, ids.Distinct().Count());
        foreach (var id in ids)
        {
            Assert.Matches(Uuid7, id!);
            Assert.Matches(ServerTaskId, id!);
            var ms = Convert.ToInt64(id!.Replace("-", "").Substring(0, 12), 16);
            Assert.InRange(ms, before, after);
        }
    }

    [Fact]
    public async Task CreateTaskConflictOnRetryReturnsTheTaskCreatedEarlier()
    {
        var h = new Script(Respond(502), Respond(409, Problem(409, "already_exists")), Respond(200, TaskJson));
        var t = await Client(h).CreateTaskAsync("q", new TaskCreate { Path = "/x" });
        Assert.Equal("t1", t.Id);
        var id = h.TaskIds().First();
        Assert.Equal("GET", h.Requests[2].Method);
        Assert.Equal($"http://pushq.test/v1/queues/q/tasks/{id}", h.Requests[2].Url);

        // The GET failing too surfaces the 409.
        h = new Script(Respond(502), Respond(409, Problem(409, "already_exists")), Respond(404, Problem(404, "not_found")));
        var ex = await Assert.ThrowsAsync<PushqException>(() => Client(h).CreateTaskAsync("q", new TaskCreate { Path = "/x" }));
        Assert.Equal(409, ex.Status);

        // A 409 on the first attempt is a real duplicate.
        h = new Script(Respond(409, Problem(409, "already_exists")));
        ex = await Assert.ThrowsAsync<PushqException>(() => Client(h).CreateTaskAsync("q", new TaskCreate { TaskId = "dup", Path = "/x" }));
        Assert.True(ex.IsCode("already_exists"));
        Assert.Single(h.Requests);
    }

    [Fact]
    public async Task RetryAfterIsHonoured()
    {
        var h = new Script(Respond(429, Problem(429, "resource_exhausted"), retryAfter: "1"), Respond(200, TaskJson));
        var sw = Stopwatch.StartNew();
        await Client(h, new RetryOptions { InitialDelay = TimeSpan.FromMilliseconds(1), MaxElapsed = TimeSpan.FromSeconds(5) }).GetTaskAsync("q", "t1");
        Assert.True(sw.Elapsed >= TimeSpan.FromMilliseconds(900), $"waited only {sw.Elapsed}");
        Assert.Equal(2, h.Requests.Count);

        // A Retry-After beyond the budget returns the 429 right away.
        h = new Script(Respond(429, Problem(429, "resource_exhausted"), retryAfter: "120"));
        sw.Restart();
        var ex = await Assert.ThrowsAsync<PushqException>(() => Client(h, new RetryOptions { MaxElapsed = TimeSpan.FromSeconds(5) }).GetTaskAsync("q", "t1"));
        Assert.Equal(429, ex.Status);
        Assert.Single(h.Requests);
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(1));

        // Without Retry-After, 429 backs off normally.
        h = new Script(Respond(429), Respond(200, TaskJson));
        await Client(h).GetTaskAsync("q", "t1");
        Assert.Equal(2, h.Requests.Count);
    }

    [Fact]
    public async Task BudgetStopsRetriesAndSurfacesTheLastError()
    {
        var h = new Script { Fallback = Respond(503, Problem(503, "unavailable")) };
        var sw = Stopwatch.StartNew();
        var ex = await Assert.ThrowsAsync<PushqException>(() => Client(h, new RetryOptions
        {
            InitialDelay = TimeSpan.FromMilliseconds(1), MaxDelay = TimeSpan.FromMilliseconds(5), MaxElapsed = TimeSpan.FromMilliseconds(100),
        }).GetQueueAsync("q"));
        Assert.Equal(503, ex.Status);
        Assert.Equal("unavailable", ex.Code);
        Assert.True(h.Requests.Count > 2);
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(2));

        h = new Script { Fallback = Fail(Reset) };
        var tx = await Assert.ThrowsAsync<HttpRequestException>(() => Client(h).GetQueueAsync("q"));
        Assert.Equal("Connection reset by peer", tx.InnerException?.Message);
        Assert.True(h.Requests.Count > 2);
    }

    [Fact]
    public async Task DisabledRetriesMakeOneAttempt()
    {
        foreach (var retry in new[] { RetryOptions.None, null, new RetryOptions { MaxElapsed = TimeSpan.Zero } })
        {
            var h = new Script(Respond(503), Respond(200, QueueJson));
            var ex = await Assert.ThrowsAsync<PushqException>(() => Client(h, retry, defaultRetry: true).GetQueueAsync("q"));
            Assert.Equal(503, ex.Status);
            Assert.Single(h.Requests);
        }
    }

    [Fact]
    public async Task CancellationStopsRetrying()
    {
        var h = new Script { Fallback = Respond(503) };
        var c = Client(h, new RetryOptions { InitialDelay = TimeSpan.FromSeconds(10), MaxDelay = TimeSpan.FromSeconds(10), MaxElapsed = TimeSpan.FromMinutes(5) });
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
        var sw = Stopwatch.StartNew();
        // Wait for a non-zero backoff so the cancel lands during a wait.
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => c.GetQueueAsync("q", cts.Token));
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(5));

        // Cancelled mid-request: not mistaken for a timeout.
        h = new Script { Fallback = Hang };
        using var cts2 = new CancellationTokenSource(TimeSpan.FromMilliseconds(50));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Client(h).GetQueueAsync("q", cts2.Token));
        Assert.Single(h.Requests);
    }

    [Fact]
    public async Task PurgeAndRunRetryOnlyWhenNotSent()
    {
        foreach (var call in new Func<PushqClient, Task>[] { c => c.PurgeQueueAsync("q"), c => c.RunTaskAsync("q", "t1") })
        {
            foreach (var failure in new[] { Respond(503), Respond(500), Respond(502), Fail(Reset), Hang })
            {
                var h = new Script(failure, Respond(200, QueueJson));
                await Assert.ThrowsAnyAsync<Exception>(() => call(Client(h, timeout: TimeSpan.FromMilliseconds(100))));
                Assert.Single(h.Requests);
            }

            foreach (var notExecuted in new[] { Fail(Refused), Fail(() => new HttpRequestException("dns", new SocketException((int)SocketError.HostNotFound))), Respond(429) })
            {
                var h = new Script(notExecuted, Respond(200, QueueJson));
                await call(Client(h));
                Assert.Equal(2, h.Requests.Count);
            }
        }
    }

    [Fact]
    public async Task BatchRetriesWholeRequestAndAdoptsItemsCreatedEarlier()
    {
        const string results = @"{""results"":[
            {""index"":0,""task"":" + TaskJson + @"},
            {""index"":1,""error"":{""code"":""already_exists"",""detail"":""exists""}},
            {""index"":2,""error"":{""code"":""invalid_argument"",""detail"":""bad""}}]}";
        var h = new Script(Fail(Reset), Respond(200, results), Respond(200, TaskJson.Replace(@"""t1""", @"""b""")));
        var input = new[] { new TaskCreate { Path = "/a" }, new TaskCreate { TaskId = "b", Path = "/b" }, new TaskCreate { Path = "/c" } };
        var r = await Client(h).CreateTasksAsync("q", input);

        Assert.Equal(3, h.Requests.Count);
        Assert.Equal(h.Requests[0].Body, h.Requests[1].Body); // same IDs on the retry
        var ids = JsonDocument.Parse(h.Requests[0].Body!).RootElement.GetProperty("tasks").EnumerateArray()
            .Select(t => t.GetProperty("task_id").GetString()).ToList();
        Assert.Matches(Uuid7, ids[0]!);
        Assert.Equal("b", ids[1]);
        Assert.Matches(Uuid7, ids[2]!);
        Assert.All(input.Where(t => t.Path != "/b"), t => Assert.Null(t.TaskId));

        Assert.Equal("http://pushq.test/v1/queues/q/tasks/b", h.Requests[2].Url);
        Assert.Equal("t1", r[0].Task?.Id);
        Assert.Equal("b", r[1].Task?.Id);
        Assert.Null(r[1].Error);
        Assert.Equal(1, r[1].Index);
        Assert.Equal("invalid_argument", r[2].Error?.Code);

        // First attempt: already_exists is a real duplicate and stays an error.
        h = new Script(Respond(200, results));
        r = await Client(h).CreateTasksAsync("q", input);
        Assert.Single(h.Requests);
        Assert.Equal("already_exists", r[1].Error?.Code);

        // A failed GET leaves the error in place.
        h = new Script(Respond(503), Respond(200, results), Respond(404, Problem(404, "not_found")));
        r = await Client(h).CreateTasksAsync("q", input, new QueueConfig());
        Assert.Equal("already_exists", r[1].Error?.Code);
        Assert.Contains(@"""create_queue"":{}", h.Requests[0].Body);
    }

    [Fact]
    public async Task DeleteNotFoundOnRetryIsSuccess()
    {
        var h = new Script(Respond(503), Respond(404, Problem(404, "not_found")));
        await Client(h).DeleteTaskAsync("q", "t1");
        h = new Script(Fail(Reset), Respond(404, Problem(404, "not_found")));
        await Client(h).DeleteQueueAsync("q");
        Assert.Equal(2, h.Requests.Count);

        h = new Script(Respond(404, Problem(404, "not_found")));
        var ex = await Assert.ThrowsAsync<PushqException>(() => Client(h).DeleteTaskAsync("q", "t1"));
        Assert.Equal(404, ex.Status);
    }

    [Fact]
    public async Task CreateQueueConflictOnRetryReturnsTheQueue()
    {
        var h = new Script(Respond(504), Respond(409, Problem(409, "already_exists")), Respond(200, QueueJson));
        var q = await Client(h).CreateQueueAsync("q");
        Assert.Equal("q", q.Name);
        Assert.Equal("http://pushq.test/v1/queues/q", h.Requests[2].Url);

        h = new Script(Respond(409, Problem(409, "already_exists")));
        await Assert.ThrowsAsync<PushqException>(() => Client(h).CreateQueueAsync("q"));
        Assert.Single(h.Requests);
    }

    [Fact]
    public async Task ConflictsAreGenuineWhenNoEarlierAttemptCouldHaveRun()
    {
        // Every earlier failure was refused/DNS/429: the request never ran, so a
        // 409/404/already_exists is real and no GET is made.
        foreach (var early in new[] { Fail(Refused), Respond(429), Fail(() => new HttpRequestException("dns", new SocketException((int)SocketError.HostNotFound))) })
        {
            var h = new Script(early, Respond(409, Problem(409, "already_exists")));
            var ex = await Assert.ThrowsAsync<PushqException>(() => Client(h).CreateTaskAsync("q", new TaskCreate { Path = "/x" }));
            Assert.Equal(409, ex.Status);
            Assert.Equal(2, h.Requests.Count);

            h = new Script(early, Respond(409, Problem(409, "already_exists")));
            await Assert.ThrowsAsync<PushqException>(() => Client(h).CreateQueueAsync("q"));
            Assert.Equal(2, h.Requests.Count);

            h = new Script(early, Respond(404, Problem(404, "not_found")));
            await Assert.ThrowsAsync<PushqException>(() => Client(h).DeleteTaskAsync("q", "t1"));
        }

        const string results = @"{""results"":[{""index"":0,""error"":{""code"":""already_exists"",""detail"":""exists""}}]}";
        var b = new Script(Fail(Refused), Respond(429), Respond(200, results));
        var r = await Client(b).CreateTasksAsync("q", new[] { new TaskCreate { TaskId = "a", Path = "/a" } });
        Assert.Equal("already_exists", r[0].Error?.Code);
        Assert.Equal(3, b.Requests.Count);

        // One earlier attempt that may have run is enough.
        var m = new Script(Fail(Refused), Respond(503), Respond(409, Problem(409, "already_exists")), Respond(200, TaskJson));
        Assert.Equal("t1", (await Client(m).CreateTaskAsync("q", new TaskCreate { Path = "/x" })).Id);
        Assert.Equal("GET", m.Requests[3].Method);
    }

    [Fact]
    public async Task BatchDuplicateIdsAdoptOnlyTheFirstOccurrence()
    {
        const string results = @"{""results"":[
            {""index"":0,""error"":{""code"":""already_exists"",""detail"":""exists""}},
            {""index"":1,""error"":{""code"":""already_exists"",""detail"":""exists""}}]}";
        var h = new Script(Respond(502), Respond(200, results), Respond(200, TaskJson));
        var r = await Client(h).CreateTasksAsync("q", new[] { new TaskCreate { TaskId = "d", Path = "/a" }, new TaskCreate { TaskId = "d", Path = "/b" } });
        Assert.Equal(3, h.Requests.Count); // one GET
        Assert.Equal("t1", r[0].Task?.Id);
        Assert.Equal("already_exists", r[1].Error?.Code);
    }

    [Fact]
    public async Task SafeCallsRetry()
    {
        var calls = new Func<PushqClient, Task>[]
        {
            c => c.UpsertQueueAsync("q"),
            c => c.PatchQueueAsync("q", new QueuePatch { State = QueueState.Paused }),
            c => c.PauseQueueAsync("q"),
            c => c.ResumeQueueAsync("q"),
            c => c.GetQueueStatsAsync("q"),
            c => c.ListQueuesAsync(),
            c => c.CountQueuesAsync(),
            c => c.ListTasksAsync("q"),
            c => c.ListAttemptsAsync("q", "t1"),
        };
        foreach (var call in calls)
        {
            var h = new Script(Respond(500), Respond(200, "{}"));
            await call(Client(h));
            Assert.Equal(2, h.Requests.Count);
            Assert.Equal(h.Requests[0].Body, h.Requests[1].Body);
        }
    }
}

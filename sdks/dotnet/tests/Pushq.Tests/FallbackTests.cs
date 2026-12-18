using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace Pushq.Tests;

internal static class FallbackFixtures
{
    public static string Dir
    {
        get
        {
            for (var d = new DirectoryInfo(AppContext.BaseDirectory); d != null; d = d.Parent)
            {
                var p = Path.Combine(d.FullName, "sdks", "testdata", "fallback");
                if (Directory.Exists(p)) return p;
                p = Path.Combine(d.FullName, "testdata", "fallback");
                if (Directory.Exists(p)) return p;
            }
            throw new DirectoryNotFoundException("sdks/testdata/fallback not found");
        }
    }

    public static byte[] Record => File.ReadAllBytes(Path.Combine(Dir, "record-v1.json"));
    public static string Key => File.ReadAllText(Path.Combine(Dir, "record-v1.key")).Trim();
    public static byte[] Lock => File.ReadAllBytes(Path.Combine(Dir, "lock-v1.json"));
}

/// <summary>A temp directory removed after the test.</summary>
internal sealed class TempDir : IDisposable
{
    public TempDir() => Path = System.IO.Path.Combine(System.IO.Path.GetTempPath(), "pushq-fb-" + Guid.NewGuid().ToString("N"));
    public string Path { get; }

    public void Dispose()
    {
        try
        {
            Directory.Delete(Path, true);
        }
        catch (DirectoryNotFoundException)
        {
        }
    }
}

/// <summary>Answers every request with the current responder; records requests.</summary>
internal sealed class Fake : HttpMessageHandler
{
    public Func<HttpRequestMessage, string?, CancellationToken, Task<HttpResponseMessage>> Responder;
    public readonly ConcurrentQueue<(string Method, string Path, string? Body)> Requests = new();

    public Fake(Func<HttpRequestMessage, string?, CancellationToken, Task<HttpResponseMessage>> responder) => Responder = responder;

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage req, CancellationToken ct)
    {
        var body = req.Content == null ? null : await req.Content.ReadAsStringAsync(ct);
        Requests.Enqueue((req.Method.Method, req.RequestUri!.AbsolutePath, body));
        return await Responder(req, body, ct);
    }

    public int Count(string method) => Requests.Count(r => r.Method == method);

    public static Func<HttpRequestMessage, string?, CancellationToken, Task<HttpResponseMessage>> Status(int status, string body = "")
        => (_, _, _) => Task.FromResult(new HttpResponseMessage((HttpStatusCode)status) { Content = new StringContent(body, Encoding.UTF8, "application/json") });

    public static Func<HttpRequestMessage, string?, CancellationToken, Task<HttpResponseMessage>> Throw(Func<Exception> e)
        => (_, _, _) => Task.FromException<HttpResponseMessage>(e());

    public static readonly Func<HttpRequestMessage, string?, CancellationToken, Task<HttpResponseMessage>> Hang = async (_, _, ct) =>
    {
        await Task.Delay(Timeout.Infinite, ct);
        throw new InvalidOperationException("unreachable");
    };

    // Echoes a created task with the posted task_id.
    public static readonly Func<HttpRequestMessage, string?, CancellationToken, Task<HttpResponseMessage>> Created = (req, body, _) =>
    {
        var id = body == null ? "t" : JsonNode.Parse(body)?["task_id"]?.GetValue<string>() ?? "t";
        return Task.FromResult(new HttpResponseMessage(HttpStatusCode.Created) { Content = new StringContent(TaskJson(id), Encoding.UTF8, "application/json") });
    };

    public static string TaskJson(string id) => $@"{{""id"":""{id}"",""queue"":""q"",""state"":""pending"",""url"":""/x"",""method"":""POST"",
        ""schedule_time"":""2026-01-02T03:04:05Z"",""created_at"":""2026-01-02T03:04:05Z"",
        ""dispatch_deadline_seconds"":600,""dispatch_count"":0,""response_count"":0}}";

    public static string Problem(int status, string code) =>
        $@"{{""type"":""about:blank"",""title"":""x"",""status"":{status},""code"":""{code}"",""detail"":""{code} detail""}}";

    public static HttpRequestException Refused() =>
        new("Connection refused (pushq.test:80)", new SocketException((int)SocketError.ConnectionRefused));
}

/// <summary>Collects callback invocations.</summary>
internal sealed class Events
{
    public readonly ConcurrentQueue<(FallbackRecordInfo Info, Exception Error)> Deferred = new();
    public readonly ConcurrentQueue<(FallbackRecordInfo Info, PushqTask? Task, bool AlreadyExisted)> Delivered = new();
    public readonly ConcurrentQueue<(FallbackRecordInfo Info, string Reason, Exception? Error)> Dropped = new();
    public readonly ConcurrentQueue<Exception> Errors = new();

    public FallbackOptions Options(IFallbackStore store, bool autoFlush = false) => new()
    {
        Store = store,
        AutoFlush = autoFlush,
        OnDeferred = (i, e) => Deferred.Enqueue((i, e)),
        OnDelivered = (i, t, a) => Delivered.Enqueue((i, t, a)),
        OnDropped = (i, r, e) => Dropped.Enqueue((i, r, e)),
        OnError = e => Errors.Enqueue(e),
    };
}

/// <summary>An in-memory store with switchable failures.</summary>
internal sealed class MemoryStore : IFallbackStore
{
    public readonly ConcurrentDictionary<string, byte[]> Records = new();
    public readonly ConcurrentDictionary<string, (string Owner, DateTimeOffset Expires)> Locks = new();
    public Exception? PutError;

    public Task PutAsync(string key, byte[] data, CancellationToken ct = default)
    {
        if (PutError != null) throw PutError;
        Records[key] = data;
        return Task.CompletedTask;
    }

    public Task<byte[]?> GetAsync(string key, CancellationToken ct = default)
        => Task.FromResult(Records.TryGetValue(key, out var d) ? d : null);

    public Task<IReadOnlyList<string>> ListAsync(CancellationToken ct = default)
        => Task.FromResult<IReadOnlyList<string>>(Records.Keys.OrderBy(k => k, StringComparer.Ordinal).ToList());

    public Task DeleteAsync(string key, CancellationToken ct = default)
    {
        Records.TryRemove(key, out _);
        Locks.TryRemove(key, out _);
        return Task.CompletedTask;
    }

    public Task<bool> TryClaimAsync(string key, string owner, TimeSpan lease, CancellationToken ct = default)
    {
        lock (Locks)
        {
            if (Locks.TryGetValue(key, out var l) && l.Expires > DateTimeOffset.UtcNow) return Task.FromResult(false);
            Locks[key] = (owner, DateTimeOffset.UtcNow + lease);
            return Task.FromResult(true);
        }
    }

    public Task ReleaseAsync(string key, string owner, CancellationToken ct = default)
    {
        lock (Locks)
        {
            if (Locks.TryGetValue(key, out var l) && l.Owner == owner) Locks.TryRemove(key, out _);
        }
        return Task.CompletedTask;
    }

    public JsonObject Record(string key) => (JsonObject)JsonNode.Parse(Records[key])!;
    public JsonObject Single() => (JsonObject)JsonNode.Parse(Records.Values.Single())!;
}

public class FallbackRecordTests
{
    [Fact]
    public void FixtureKeyMatches()
    {
        var o = JsonNode.Parse(FallbackFixtures.Record)!;
        var key = FallbackRecord.KeyFor(o["base_url"]!.GetValue<string>(), o["queue"]!.GetValue<string>(), o["task_id"]!.GetValue<string>());
        Assert.Equal(FallbackFixtures.Key, key);
        Assert.Matches("^[0-9a-f]{32}$", key);
    }

    [Fact]
    public void FixtureParsesAndRoundTrips()
    {
        var rec = FallbackRecord.Parse(FallbackFixtures.Record, FallbackFixtures.Key);
        Assert.Equal("https://api.pushqueue.dev", rec.BaseUrl);
        Assert.Equal("emails/welcome", rec.Queue);
        Assert.Equal("019b3a1e-6c2f-7d4a-9b1e-2f6a8c0d4e51", rec.TaskId);
        Assert.Equal(new DateTimeOffset(2026, 12, 18, 14, 0, 0, TimeSpan.Zero), rec.SavedAt);
        Assert.True(rec.MayHaveApplied);
        Assert.Equal(4, rec.Attempts);
        Assert.Equal("502 Bad Gateway", rec.LastError);
        Assert.Equal(new DateTimeOffset(2026, 12, 19, 15, 0, 0, TimeSpan.Zero), rec.ExpiresAt);
        Assert.Equal(FallbackFixtures.Key, rec.Key);
        Assert.True(JsonNode.DeepEquals(JsonNode.Parse(FallbackFixtures.Record), JsonNode.Parse(rec.Serialize())));
    }

    [Fact]
    public void UnknownFieldsAreKeptAndOtherVersionsRejected()
    {
        var o = (JsonObject)JsonNode.Parse(FallbackFixtures.Record)!;
        o["future_field"] = "x";
        var rec = FallbackRecord.Parse(Encoding.UTF8.GetBytes(o.ToJsonString()), "k");
        rec.Attempts = 5;
        var back = JsonNode.Parse(rec.Serialize())!;
        Assert.Equal("x", back["future_field"]!.GetValue<string>());
        Assert.Equal(5, back["attempts"]!.GetValue<int>());

        foreach (var bad in new[] { "2", "0", "\"1\"" })
        {
            var b = (JsonObject)JsonNode.Parse(FallbackFixtures.Record)!;
            b["v"] = JsonNode.Parse(bad);
            Assert.Throws<FallbackRecordException>(() => FallbackRecord.Parse(Encoding.UTF8.GetBytes(b.ToJsonString()), "k"));
        }
        Assert.Throws<FallbackRecordException>(() => FallbackRecord.Parse(Encoding.UTF8.GetBytes("{not json"), "k"));
        Assert.Throws<FallbackRecordException>(() => FallbackRecord.Parse(Encoding.UTF8.GetBytes("[]"), "k"));
    }

    [Fact]
    public void LockFixtureParses()
    {
        Assert.True(FallbackLock.TryParse(FallbackFixtures.Lock, out var owner, out var exp));
        Assert.Equal("3f6c2a9e8b7d4c1a", owner);
        Assert.Equal(new DateTimeOffset(2026, 12, 18, 14, 1, 0, TimeSpan.Zero), exp);
        Assert.True(FallbackLock.TryParse(FallbackLock.Create("abc", exp), out var o2, out var e2));
        Assert.Equal(("abc", exp), (o2, e2));
    }

    [Fact]
    public void TimesUseMillisecondPrecision()
    {
        Assert.Equal("2026-12-18T14:00:00Z", FallbackRecord.Time(new DateTimeOffset(2026, 12, 18, 14, 0, 0, TimeSpan.Zero)));
        Assert.Equal("2026-12-18T14:00:00.123Z", FallbackRecord.Time(new DateTimeOffset(2026, 12, 18, 15, 0, 0, TimeSpan.FromHours(1)).AddTicks(1234567)));
    }
}

public class DirectoryStoreTests
{
    private static byte[] B(string s) => Encoding.UTF8.GetBytes(s);

    [Fact]
    public async Task PutGetListDelete()
    {
        using var tmp = new TempDir();
        var s = new DirectoryStore(Path.Combine(tmp.Path, "a", "b"));
        Assert.Empty(await s.ListAsync());
        Assert.Null(await s.GetAsync("k1"));
        await s.PutAsync("k1", B("one"));
        await s.PutAsync("k2", B("two"));
        await s.PutAsync("k1", B("uno"));
        Assert.Equal(new[] { "k1", "k2" }, await s.ListAsync());
        Assert.Equal("uno", Encoding.UTF8.GetString((await s.GetAsync("k1"))!));
        Assert.True(await s.TryClaimAsync("k1", "o1", TimeSpan.FromMinutes(1)));
        await s.DeleteAsync("k1");
        await s.DeleteAsync("k1"); // idempotent
        Assert.False(File.Exists(Path.Combine(s.Path, "k1.lock")));
        Assert.Equal(new[] { "k2" }, await s.ListAsync());
        await Assert.ThrowsAsync<ArgumentException>(() => s.PutAsync("../evil", B("x")));
        await Assert.ThrowsAsync<ArgumentException>(() => s.GetAsync(".hidden"));
    }

    [Fact]
    public async Task Permissions()
    {
        if (OperatingSystem.IsWindows()) return;
        using var tmp = new TempDir();
        var s = new DirectoryStore(Path.Combine(tmp.Path, "parent", "store"));
        Assert.Equal(UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute, File.GetUnixFileMode(s.Path));
        Assert.Equal(UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute, File.GetUnixFileMode(Path.Combine(tmp.Path, "parent")));
        await s.PutAsync("k", B("{}"));
        Assert.Equal(UnixFileMode.UserRead | UnixFileMode.UserWrite, File.GetUnixFileMode(Path.Combine(s.Path, "k.json")));
        await s.TryClaimAsync("k", "o", TimeSpan.FromMinutes(1));
        Assert.Equal(UnixFileMode.UserRead | UnixFileMode.UserWrite, File.GetUnixFileMode(Path.Combine(s.Path, "k.lock")));
    }

    [Fact]
    public async Task AtomicWritesAndTempFiles()
    {
        using var tmp = new TempDir();
        var s = new DirectoryStore(tmp.Path);
        var big = new byte[1 << 20];
        new Random(1).NextBytes(big);
        // Readers never see a partial record while it's being replaced.
        await s.PutAsync("k", big);
        var stop = false;
        var reader = Task.Run(async () =>
        {
            var seen = 0;
            while (!Volatile.Read(ref stop))
            {
                var d = await s.GetAsync("k");
                Assert.NotNull(d);
                Assert.Equal(big.Length, d!.Length);
                seen++;
            }
            return seen;
        });
        for (var i = 0; i < 20; i++) await s.PutAsync("k", big);
        Volatile.Write(ref stop, true);
        Assert.True(await reader > 0);
        Assert.Equal(new[] { "k.json" }, Directory.GetFiles(tmp.Path).Select(Path.GetFileName));

        // Temp files are ignored by List, and cleaned once older than an hour.
        var fresh = Path.Combine(tmp.Path, ".k.json.abc.tmp");
        var stale = Path.Combine(tmp.Path, ".k2.json.def.tmp");
        File.WriteAllText(fresh, "partial");
        File.WriteAllText(stale, "partial");
        File.SetLastWriteTimeUtc(stale, DateTime.UtcNow.AddHours(-2));
        File.WriteAllText(Path.Combine(tmp.Path, "notes.txt"), "x");
        Assert.Equal(new[] { "k" }, await s.ListAsync());
        Assert.True(File.Exists(fresh));
        Assert.False(File.Exists(stale));
    }

    [Fact]
    public async Task LimitsThrowStoreFullButReplacingIsAllowed()
    {
        using var tmp = new TempDir();
        var s = new DirectoryStore(tmp.Path, maxRecords: 2, maxBytes: 100);
        await s.PutAsync("a", B("1"));
        await s.PutAsync("b", B("2"));
        await Assert.ThrowsAsync<StoreFullException>(() => s.PutAsync("c", B("3")));
        await s.PutAsync("a", new byte[90]); // replacing: always allowed

        var s2 = new DirectoryStore(Path.Combine(tmp.Path, "bytes"), maxRecords: 10, maxBytes: 10);
        await s2.PutAsync("a", new byte[6]);
        await Assert.ThrowsAsync<StoreFullException>(() => s2.PutAsync("b", new byte[5]));
        await s2.PutAsync("b", new byte[4]);
    }

    [Fact]
    public async Task Locks()
    {
        using var tmp = new TempDir();
        var s = new DirectoryStore(tmp.Path);
        Assert.True(await s.TryClaimAsync("k", "o1", TimeSpan.FromMinutes(1)));
        Assert.False(await s.TryClaimAsync("k", "o2", TimeSpan.FromMinutes(1)));
        Assert.False(await s.TryClaimAsync("k", "o1", TimeSpan.FromMinutes(1))); // held, even by the same owner
        await s.ReleaseAsync("k", "o2"); // not the owner: kept
        Assert.False(await s.TryClaimAsync("k", "o2", TimeSpan.FromMinutes(1)));
        await s.ReleaseAsync("k", "o1");
        Assert.True(await s.TryClaimAsync("k", "o2", TimeSpan.FromMinutes(1)));

        // An expired lock (the shared fixture, from the past) is taken over.
        File.WriteAllBytes(Path.Combine(tmp.Path, "old.lock"), FallbackFixtures.Lock);
        Assert.True(await s.TryClaimAsync("old", "o3", TimeSpan.FromMinutes(1)));
        Assert.False(await s.TryClaimAsync("old", "3f6c2a9e8b7d4c1a", TimeSpan.FromMinutes(1)));
        // Short leases expire.
        Assert.True(await s.TryClaimAsync("short", "o1", TimeSpan.FromMilliseconds(50)));
        await Task.Delay(100);
        Assert.True(await s.TryClaimAsync("short", "o2", TimeSpan.FromMinutes(1)));
        // A lock that isn't JSON expires one lease (60s) after its mtime.
        var junk = Path.Combine(tmp.Path, "junk.lock");
        File.WriteAllText(junk, "{half-writ");
        Assert.False(await s.TryClaimAsync("junk", "o1", TimeSpan.FromMinutes(1)));
        File.SetLastWriteTimeUtc(junk, DateTime.UtcNow.AddSeconds(-61));
        Assert.True(await s.TryClaimAsync("junk", "o1", TimeSpan.FromMinutes(1)));
        // Locks are not records.
        Assert.Empty(await s.ListAsync());
    }
}

public class EnqueueTests
{
    private const string Base = "http://pushq.test";

    internal static PushqClient Client(Fake h, IFallbackStore? store, Events? ev = null, RetryOptions? retry = null, TimeSpan? timeout = null,
        Action<FallbackOptions>? configure = null, string apiKey = "pq_secret_key")
    {
        var http = new HttpClient(h);
        if (timeout != null) http.Timeout = timeout.Value;
        FallbackOptions? fb = null;
        if (store != null)
        {
            fb = (ev ?? new Events()).Options(store);
            configure?.Invoke(fb);
        }
        return new PushqClient(new PushqClientOptions
        {
            BaseUrl = Base,
            ApiKey = apiKey,
            HttpClient = http,
            Retry = retry ?? ClientTests.FastRetry,
            Fallback = fb,
        });
    }

    private static readonly Regex Uuid7 = new("^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$");

    [Fact]
    public async Task CreatedWhenPushqAnswers()
    {
        var store = new MemoryStore();
        var h = new Fake(Fake.Created);
        using var c = Client(h, store);
        var r = await c.EnqueueAsync("q", new TaskCreate { Path = "/x" });
        Assert.Equal(EnqueueStatus.Created, r.Status);
        Assert.NotNull(r.Task);
        Assert.Null(r.Error);
        Assert.Matches(Uuid7, r.TaskId);
        Assert.Equal(r.TaskId, r.Task!.Id);
        Assert.Empty(store.Records);
    }

    [Fact]
    public async Task DeferredOn503AfterRetries()
    {
        var store = new MemoryStore();
        var ev = new Events();
        var h = new Fake(Fake.Status(503, Fake.Problem(503, "unavailable")));
        using var c = Client(h, store, ev);
        var before = DateTimeOffset.UtcNow;
        var r = await c.EnqueueAsync("emails/welcome", new TaskCreate
        {
            Path = "/send",
            JsonBody = new { secret_body = "do-not-log" },
            Delay = TimeSpan.FromSeconds(90),
            ExpireAfter = TimeSpan.FromHours(1),
        });
        Assert.Equal(EnqueueStatus.Deferred, r.Status);
        Assert.Null(r.Task);
        Assert.Equal(503, Assert.IsType<PushqException>(r.Error).Status);
        Assert.True(h.Count("POST") > 1, "retried before deferring");

        var key = FallbackRecord.KeyFor(Base, "emails/welcome", r.TaskId);
        var rec = store.Record(key);
        Assert.Equal(1, rec["v"]!.GetValue<int>());
        Assert.Equal(Base, rec["base_url"]!.GetValue<string>());
        Assert.Equal("emails/welcome", rec["queue"]!.GetValue<string>());
        Assert.Equal(r.TaskId, rec["task_id"]!.GetValue<string>());
        Assert.True(rec["may_have_applied"]!.GetValue<bool>());
        Assert.Equal(h.Count("POST"), rec["attempts"]!.GetValue<int>());
        Assert.Equal("503 unavailable", rec["last_error"]!.GetValue<string>());
        var req = rec["request"]!.AsObject();
        Assert.Equal(r.TaskId, req["task_id"]!.GetValue<string>());
        Assert.Equal("do-not-log", req["json_body"]!["secret_body"]!.GetValue<string>());
        Assert.False(req.ContainsKey("delay_seconds"));
        Assert.False(req.ContainsKey("expire_after_seconds"));
        var schedule = DateTimeOffset.Parse(req["schedule_time"]!.GetValue<string>());
        var expires = DateTimeOffset.Parse(req["expires_at"]!.GetValue<string>());
        Assert.InRange(schedule, before.AddSeconds(90).AddMilliseconds(-1), DateTimeOffset.UtcNow.AddSeconds(90));
        Assert.Equal(TimeSpan.FromSeconds(3510), expires - schedule);
        Assert.Matches(@"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{1,3})?Z$", req["schedule_time"]!.GetValue<string>());
        // The request sent to pushq kept the relative fields.
        Assert.Contains("\"delay_seconds\":90", h.Requests.First().Body);

        var raw = Encoding.UTF8.GetString(store.Records[key]);
        Assert.DoesNotContain("pq_secret_key", raw);
        Assert.DoesNotContain("do-not-log", rec["last_error"]!.GetValue<string>());

        var (info, err) = Assert.Single(ev.Deferred);
        Assert.Equal(key, info.Key);
        Assert.Equal(r.TaskId, info.TaskId);
        Assert.Same(r.Error, err);
        Assert.Equal(1, await c.PendingCountAsync());
    }

    [Fact]
    public async Task DeferredOnConnectionRefusedIsNotMayHaveApplied()
    {
        var store = new MemoryStore();
        using var c = Client(new Fake(Fake.Throw(Fake.Refused)), store);
        var r = await c.EnqueueAsync("q", new TaskCreate { Path = "/x" });
        Assert.Equal(EnqueueStatus.Deferred, r.Status);
        Assert.IsType<HttpRequestException>(r.Error);
        Assert.False(store.Single()["may_have_applied"]!.GetValue<bool>());
    }

    [Fact]
    public async Task DeferredOnRealClosedPort()
    {
        var store = new MemoryStore();
        var port = PushqServer.FreePort();
        using var c = new PushqClient(new PushqClientOptions
        {
            BaseUrl = $"http://127.0.0.1:{port}/",
            Retry = RetryOptions.None,
            Fallback = new FallbackOptions { Store = store, AutoFlush = false },
        });
        var r = await c.EnqueueAsync("q", new TaskCreate { Path = "/x" });
        Assert.Equal(EnqueueStatus.Deferred, r.Status);
        var rec = store.Single();
        Assert.False(rec["may_have_applied"]!.GetValue<bool>());
        Assert.Equal($"http://127.0.0.1:{port}", rec["base_url"]!.GetValue<string>());
        Assert.Equal(1, rec["attempts"]!.GetValue<int>());
    }

    [Fact]
    public async Task DeferredOnTimeoutAnd429()
    {
        var store = new MemoryStore();
        using (var c = Client(new Fake(Fake.Hang), store, retry: RetryOptions.None, timeout: TimeSpan.FromMilliseconds(100)))
        {
            var r = await c.EnqueueAsync("q", new TaskCreate { Path = "/x" });
            Assert.Equal(EnqueueStatus.Deferred, r.Status);
            Assert.True(store.Single()["may_have_applied"]!.GetValue<bool>());
        }
        store.Records.Clear();
        using (var c = Client(new Fake(Fake.Status(429, Fake.Problem(429, "resource_exhausted"))), store, retry: RetryOptions.None))
        {
            var r = await c.EnqueueAsync("q", new TaskCreate { Path = "/x" });
            Assert.Equal(EnqueueStatus.Deferred, r.Status);
            Assert.False(store.Single()["may_have_applied"]!.GetValue<bool>());
        }
        foreach (var status in new[] { 500, 502, 504 })
        {
            store.Records.Clear();
            using var c = Client(new Fake(Fake.Status(status, "<html>proxy</html>")), store, retry: RetryOptions.None);
            Assert.Equal(EnqueueStatus.Deferred, (await c.EnqueueAsync("q", new TaskCreate { Path = "/x" })).Status);
        }
    }

    [Fact]
    public async Task ClientErrorsAreNeverDeferred()
    {
        foreach (var (status, code) in new[] { (400, "invalid_argument"), (401, "unauthenticated"), (403, "permission_denied"), (404, "not_found"), (409, "already_exists"), (413, "payload_too_large") })
        {
            var store = new MemoryStore();
            var ev = new Events();
            var h = new Fake(Fake.Status(status, Fake.Problem(status, code)));
            using var c = Client(h, store, ev);
            var e = await Assert.ThrowsAsync<PushqException>(() => c.EnqueueAsync("q", new TaskCreate { Path = "/x" }));
            Assert.Equal(status, e.Status);
            Assert.Equal(1, h.Count("POST"));
            Assert.Empty(store.Records);
            Assert.Empty(ev.Deferred);
        }
    }

    [Fact]
    public async Task ValidationAndCancellationAreNotDeferred()
    {
        var store = new MemoryStore();
        var h = new Fake(Fake.Hang);
        using var c = Client(h, store);
        await Assert.ThrowsAsync<ArgumentException>(() => c.EnqueueAsync("q", new TaskCreate { Path = "/x", Url = "http://y" }));
        await Assert.ThrowsAsync<ArgumentException>(() => c.EnqueueAsync("", new TaskCreate { Path = "/x" }));
        Assert.Empty(h.Requests);

        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => c.EnqueueAsync("q", new TaskCreate { Path = "/x" }, cts.Token));
        Assert.Empty(store.Records);
    }

    [Fact]
    public async Task StoreFailureThrowsTheOriginalError()
    {
        var store = new MemoryStore { PutError = new StoreFullException("full") };
        var ev = new Events();
        using var c = Client(new Fake(Fake.Status(503, Fake.Problem(503, "unavailable"))), store, ev);
        var e = await Assert.ThrowsAsync<PushqException>(() => c.EnqueueAsync("q", new TaskCreate { Path = "/x" }));
        Assert.Equal(503, e.Status);
        Assert.Same(store.PutError, e.Data["pushq.fallback_store_error"]);
        Assert.Same(store.PutError, Assert.Single(ev.Errors));
        Assert.Empty(ev.Deferred);

        // A real full DirectoryStore.
        using var tmp = new TempDir();
        var dir = new DirectoryStore(tmp.Path, maxRecords: 1);
        await dir.PutAsync("other", new byte[] { 1 });
        using var c2 = Client(new Fake(Fake.Throw(Fake.Refused)), dir);
        var e2 = await Assert.ThrowsAsync<HttpRequestException>(() => c2.EnqueueAsync("q", new TaskCreate { Path = "/x" }));
        Assert.IsType<StoreFullException>(e2.Data["pushq.fallback_store_error"]);
    }

    [Fact]
    public async Task WithoutStoreBehavesLikeCreateTask()
    {
        var h = new Fake(Fake.Status(503, Fake.Problem(503, "unavailable")));
        using var c = Client(h, null);
        await Assert.ThrowsAsync<PushqException>(() => c.EnqueueAsync("q", new TaskCreate { Path = "/x" }));
        h.Responder = Fake.Created;
        var r = await c.EnqueueAsync("q", new TaskCreate { Path = "/x", TaskId = "mine" });
        Assert.Equal(EnqueueStatus.Created, r.Status);
        Assert.Equal("mine", r.TaskId);
        Assert.Equal(0, await c.PendingCountAsync());
        var report = await c.FlushAsync();
        Assert.Equal((0, 0, 0), (report.Delivered, report.Dropped, report.Remaining));
    }

    [Fact]
    public async Task TaskIdGeneratedEvenWithRetriesOff()
    {
        var h = new Fake(Fake.Created);
        using var c = Client(h, new MemoryStore(), retry: RetryOptions.None);
        var r = await c.EnqueueAsync("q", new TaskCreate { Path = "/x" });
        var sent = JsonNode.Parse(h.Requests.Single().Body!)!["task_id"]!.GetValue<string>();
        Assert.Matches(Uuid7, sent);
        Assert.Equal(sent, r.TaskId);
        // CreateTaskAsync with retries off still lets the server pick.
        await c.CreateTaskAsync("q", new TaskCreate { Path = "/x" });
        Assert.Null(JsonNode.Parse(h.Requests.Last().Body!)!["task_id"]);
    }

    [Fact]
    public async Task EnqueueTasksWholeFailureSavesEveryItem()
    {
        var store = new MemoryStore();
        var ev = new Events();
        using var c = Client(new Fake(Fake.Status(502, "bad gateway")), store, ev);
        var cq = new QueueConfig { Target = new Target { BaseUrl = "https://app.example.com", SigningSecret = "whsec_x" } };
        var results = await c.EnqueueTasksAsync("q", new[] { new TaskCreate { Path = "/a" }, new TaskCreate { Path = "/b", TaskId = "b-1" } }, cq);
        Assert.Equal(2, results.Count);
        Assert.All(results, r => Assert.Equal(EnqueueStatus.Deferred, r.Status));
        Assert.Equal(new[] { 0, 1 }, results.Select(r => r.Index));
        Assert.Equal("b-1", results[1].TaskId);
        Assert.Equal(2, store.Records.Count);
        var rec = store.Record(FallbackRecord.KeyFor(Base, "q", "b-1"));
        Assert.Equal("/b", rec["request"]!["path"]!.GetValue<string>());
        Assert.Equal("https://app.example.com", rec["request"]!["create_queue"]!["target"]!["base_url"]!.GetValue<string>());
        Assert.Equal(2, ev.Deferred.Count);

        await Assert.ThrowsAsync<ArgumentException>(() => c.EnqueueTasksAsync("q", new[] { new TaskCreate { Path = "/a", CreateQueue = cq } }));
    }

    [Fact]
    public async Task EnqueueTasksWholeFailureWithFullStoreSavesNothing()
    {
        var store = new MemoryStore();
        var calls = 0;
        var full = new FailingAfter(store, 1, () => calls++);
        using var c = Client(new Fake(Fake.Status(503, "")), full);
        var e = await Assert.ThrowsAsync<PushqException>(() => c.EnqueueTasksAsync("q", new[] { new TaskCreate { Path = "/a" }, new TaskCreate { Path = "/b" } }));
        Assert.Equal(503, e.Status);
        Assert.Empty(store.Records);
    }

    private sealed class FailingAfter : IFallbackStore
    {
        private readonly MemoryStore _inner;
        private int _left;
        private readonly Action _onPut;

        public FailingAfter(MemoryStore inner, int puts, Action onPut)
        {
            _inner = inner;
            _left = puts;
            _onPut = onPut;
        }

        public Task PutAsync(string key, byte[] data, CancellationToken ct = default)
        {
            _onPut();
            if (_left-- <= 0) throw new StoreFullException("full");
            return _inner.PutAsync(key, data, ct);
        }

        public Task<byte[]?> GetAsync(string key, CancellationToken ct = default) => _inner.GetAsync(key, ct);
        public Task<IReadOnlyList<string>> ListAsync(CancellationToken ct = default) => _inner.ListAsync(ct);
        public Task DeleteAsync(string key, CancellationToken ct = default) => _inner.DeleteAsync(key, ct);
        public Task<bool> TryClaimAsync(string key, string owner, TimeSpan lease, CancellationToken ct = default) => _inner.TryClaimAsync(key, owner, lease, ct);
        public Task ReleaseAsync(string key, string owner, CancellationToken ct = default) => _inner.ReleaseAsync(key, owner, ct);
    }

    [Fact]
    public async Task EnqueueTasksPerItemInternalIsDeferred()
    {
        var store = new MemoryStore();
        Fake? h = null;
        h = new Fake((_, body, _) =>
        {
            var ids = JsonNode.Parse(body!)!["tasks"]!.AsArray().Select(t => t!["task_id"]!.GetValue<string>()).ToList();
            var json = $@"{{""results"":[{{""index"":0,""task"":{Fake.TaskJson(ids[0])}}},
                {{""index"":1,""error"":{{""code"":""internal"",""detail"":""db hiccup""}}}},
                {{""index"":2,""error"":{{""code"":""invalid_argument"",""detail"":""bad path""}}}}]}}";
            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(json, Encoding.UTF8, "application/json") });
        });
        using var c = Client(h, store);
        var r = await c.EnqueueTasksAsync("q", new[] { new TaskCreate { Path = "/a" }, new TaskCreate { Path = "/b" }, new TaskCreate { Path = "bad" } });
        Assert.Equal(new[] { EnqueueStatus.Created, EnqueueStatus.Deferred, EnqueueStatus.Failed }, r.Select(x => x.Status));
        Assert.NotNull(r[0].Task);
        Assert.Equal("internal", r[1].ItemError!.Code);
        Assert.Equal("internal", Assert.IsType<PushqException>(r[1].Error).Code);
        Assert.Equal("invalid_argument", r[2].ItemError!.Code);
        Assert.All(r, x => Assert.Matches(Uuid7, x.TaskId));
        var rec = store.Single();
        Assert.Equal(r[1].TaskId, rec["task_id"]!.GetValue<string>());
        Assert.True(rec["may_have_applied"]!.GetValue<bool>());
    }
}

public class FlusherTests
{
    private const string Base = "http://pushq.test";

    // Defers `n` tasks into store via a 503, then returns the client with the given responder.
    private static async Task<(PushqClient Client, Fake H, List<string> Ids)> Deferred(IFallbackStore store, Events ev, int n,
        Action<FallbackOptions>? configure = null)
    {
        var h = new Fake(Fake.Status(503, Fake.Problem(503, "unavailable")));
        var c = EnqueueTests.Client(h, store, ev, RetryOptions.None, configure: configure);
        var ids = new List<string>();
        for (var i = 0; i < n; i++) ids.Add((await c.EnqueueAsync("q", new TaskCreate { Path = "/p" + i })).TaskId);
        while (h.Requests.TryDequeue(out _))
        {
        }
        return (c, h, ids);
    }

    [Fact]
    public async Task DeliversAndDeletes()
    {
        var store = new MemoryStore();
        var ev = new Events();
        var (c, h, ids) = await Deferred(store, ev, 2);
        using (c)
        {
            var requests = store.Records.ToDictionary(kv => kv.Key, kv => JsonNode.Parse(kv.Value)!["request"]!.ToJsonString());
            h.Responder = Fake.Created;
            var report = await c.FlushAsync();
            Assert.Equal((2, 0, 0), (report.Delivered, report.Dropped, report.Remaining));
            Assert.Empty(report.Errors);
            Assert.Empty(store.Records);
            Assert.Empty(store.Locks);
            Assert.Equal(2, h.Count("POST"));
            Assert.All(h.Requests, r => Assert.Contains(r.Body, requests.Values)); // the stored request, verbatim
            Assert.All(ev.Delivered, d => Assert.False(d.AlreadyExisted));
            Assert.Equal(ids.OrderBy(x => x), ev.Delivered.Select(d => d.Task!.Id).OrderBy(x => x));
        }
    }

    [Fact]
    public async Task AlreadyExistsIsDelivered()
    {
        var store = new MemoryStore();
        var ev = new Events();
        var (c, h, ids) = await Deferred(store, ev, 1);
        using (c)
        {
            h.Responder = (req, _, _) => req.Method == HttpMethod.Post
                ? Fake.Status(409, Fake.Problem(409, "already_exists"))(req, null, default)
                : Fake.Status(200, Fake.TaskJson(ids[0]))(req, null, default);
            var report = await c.FlushAsync();
            Assert.Equal(1, report.Delivered);
            var d = Assert.Single(ev.Delivered);
            Assert.True(d.AlreadyExisted);
            Assert.Equal(ids[0], d.Task!.Id);
            Assert.Empty(store.Records);
        }
    }

    [Fact]
    public async Task StopsOnDeferrableFailureAndUpdatesRecord()
    {
        var store = new MemoryStore();
        var ev = new Events();
        var (c, h, _) = await Deferred(store, ev, 3);
        using (c)
        {
            h.Responder = Fake.Throw(Fake.Refused);
            var report = await c.FlushAsync();
            Assert.Equal((0, 0, 3), (report.Delivered, report.Dropped, report.Remaining));
            Assert.Equal(1, h.Count("POST")); // one attempt, then stop
            Assert.Equal(1, store.Records.Values.Count(v => JsonNode.Parse(v)!["attempts"]!.GetValue<int>() == 2));
            Assert.Contains(store.Records.Values, v => JsonNode.Parse(v)!["last_error"]!.GetValue<string>().Contains("HttpRequestException"));
            Assert.Empty(store.Locks);
            Assert.Empty(ev.Errors);
        }
    }

    [Fact]
    public async Task UnauthorizedKeepsRecordsAndStops()
    {
        var store = new MemoryStore();
        var ev = new Events();
        var (c, h, _) = await Deferred(store, ev, 2);
        using (c)
        {
            h.Responder = Fake.Status(401, Fake.Problem(401, "unauthenticated"));
            var report = await c.FlushAsync();
            Assert.Equal((0, 0, 2), (report.Delivered, report.Dropped, report.Remaining));
            Assert.Equal(1, h.Count("POST"));
            Assert.Equal(401, Assert.IsType<PushqException>(Assert.Single(ev.Errors)).Status);
            Assert.Single(report.Errors);
            Assert.Equal(2, store.Records.Count);
        }
    }

    [Fact]
    public async Task RejectedRecordsAreDropped()
    {
        var store = new MemoryStore();
        var ev = new Events();
        var (c, h, _) = await Deferred(store, ev, 2);
        using (c)
        {
            h.Responder = Fake.Status(400, Fake.Problem(400, "invalid_argument"));
            var report = await c.FlushAsync();
            Assert.Equal((0, 2, 0), (report.Delivered, report.Dropped, report.Remaining));
            Assert.All(ev.Dropped, d => Assert.Equal("rejected: invalid_argument", d.Reason));
            Assert.All(ev.Dropped, d => Assert.IsType<PushqException>(d.Error));
            Assert.Empty(store.Records);
        }
    }

    [Fact]
    public async Task UnknownFailuresKeepTheRecordAndStop()
    {
        foreach (var responder in new[] { Fake.Status(501, Fake.Problem(501, "unimplemented")), Fake.Status(302, ""), Fake.Status(201, "not json") })
        {
            var store = new MemoryStore();
            var ev = new Events();
            var (c, h, _) = await Deferred(store, ev, 2);
            using (c)
            {
                var before = store.Records.ToDictionary(kv => kv.Key, kv => kv.Value);
                h.Responder = responder;
                var report = await c.FlushAsync();
                Assert.Equal((0, 0, 2), (report.Delivered, report.Dropped, report.Remaining));
                Assert.Equal(1, h.Count("POST"));
                Assert.Single(ev.Errors);
                Assert.Single(report.Errors);
                Assert.Empty(ev.Dropped);
                Assert.Equal(before.Keys.OrderBy(k => k), store.Records.Keys.OrderBy(k => k));
                Assert.Empty(store.Locks);
            }
        }
    }

    [Fact]
    public async Task ExpiredAndTooOldRecordsAreDropped()
    {
        var store = new MemoryStore();
        var ev = new Events();
        var h = new Fake(Fake.Throw(Fake.Refused));
        using var c = EnqueueTests.Client(h, store, ev, RetryOptions.None, configure: o => o.MaxAge = TimeSpan.FromMilliseconds(300));
        var expiring = await c.EnqueueAsync("q", new TaskCreate { Path = "/x", ExpireAfter = TimeSpan.FromMilliseconds(100) });
        await Task.Delay(150);
        h.Responder = Fake.Created;
        while (h.Requests.TryDequeue(out _))
        {
        }
        var report = await c.FlushAsync();
        Assert.Equal(1, report.Dropped);
        Assert.Equal("expired", Assert.Single(ev.Dropped).Reason);
        Assert.Empty(h.Requests);

        h.Responder = Fake.Throw(Fake.Refused);
        await c.EnqueueAsync("q", new TaskCreate { Path = "/x" });
        await Task.Delay(400);
        h.Responder = Fake.Created;
        report = await c.FlushAsync();
        Assert.Equal(1, report.Dropped);
        Assert.Equal("max_age", ev.Dropped.Last().Reason);
        Assert.Empty(store.Records);
        Assert.NotEqual(expiring.TaskId, ev.Dropped.Last().Info.TaskId);
    }

    [Fact]
    public async Task DedupGuardChecksBeforeResending()
    {
        var store = new MemoryStore();
        var ev = new Events();
        var (c, h, ids) = await Deferred(store, ev, 2, o => o.DedupCheckAfter = TimeSpan.Zero);
        using (c)
        {
            await Task.Delay(5);
            // First record exists in pushq; second doesn't.
            var existing = ids[0];
            h.Responder = (req, body, ct) =>
            {
                if (req.Method == HttpMethod.Get)
                    return req.RequestUri!.AbsolutePath.EndsWith("/" + existing)
                        ? Fake.Status(200, Fake.TaskJson(existing))(req, body, ct)
                        : Fake.Status(404, Fake.Problem(404, "not_found"))(req, body, ct);
                return Fake.Created(req, body, ct);
            };
            var report = await c.FlushAsync();
            Assert.Equal(2, report.Delivered);
            Assert.Equal(2, h.Count("GET"));
            Assert.Equal(1, h.Count("POST"));
            Assert.Equal(ids[1], JsonNode.Parse(h.Requests.Single(r => r.Method == "POST").Body!)!["task_id"]!.GetValue<string>());
            Assert.True(ev.Delivered.Single(d => d.Info.TaskId == existing).AlreadyExisted);
            Assert.False(ev.Delivered.Single(d => d.Info.TaskId == ids[1]).AlreadyExisted);
        }
    }

    [Fact]
    public async Task DedupGuardFailureIsASendFailure()
    {
        var store = new MemoryStore();
        var ev = new Events();
        var (c, h, _) = await Deferred(store, ev, 1, o => o.DedupCheckAfter = TimeSpan.Zero);
        using (c)
        {
            await Task.Delay(5);
            h.Responder = Fake.Status(503, "");
            var report = await c.FlushAsync();
            Assert.Equal(1, report.Remaining);
            Assert.Equal(1, h.Count("GET"));
            Assert.Equal(0, h.Count("POST"));
            Assert.Equal(2, store.Single()["attempts"]!.GetValue<int>());
        }
    }

    [Fact]
    public async Task OtherServersRecordsAndBadRecordsAreLeft()
    {
        var store = new MemoryStore();
        var ev = new Events();
        var fixture = (JsonObject)JsonNode.Parse(FallbackFixtures.Record)!; // base_url https://api.pushqueue.dev
        await store.PutAsync(FallbackFixtures.Key, Encoding.UTF8.GetBytes(fixture.ToJsonString()));
        fixture["v"] = 2;
        await store.PutAsync("v2", Encoding.UTF8.GetBytes(fixture.ToJsonString()));
        await store.PutAsync("junk", Encoding.UTF8.GetBytes("{"));
        var h = new Fake(Fake.Created);
        using var c = EnqueueTests.Client(h, store, ev);
        var report = await c.FlushAsync();
        Assert.Equal((0, 0, 3), (report.Delivered, report.Dropped, report.Remaining));
        Assert.Empty(h.Requests);
        Assert.Equal(2, ev.Errors.Count);
        Assert.All(ev.Errors, e => Assert.IsType<FallbackRecordException>(e));
        Assert.Equal(3, store.Records.Count);
        Assert.Empty(store.Locks);
    }

    [Fact]
    public async Task RecordsClaimedElsewhereAreSkipped()
    {
        var store = new MemoryStore();
        var ev = new Events();
        var (c, h, _) = await Deferred(store, ev, 1);
        using (c)
        {
            var key = store.Records.Keys.Single();
            Assert.True(await store.TryClaimAsync(key, "someone-else", TimeSpan.FromMinutes(1)));
            h.Responder = Fake.Created;
            var report = await c.FlushAsync();
            Assert.Equal((0, 1), (report.Delivered, report.Remaining));
            Assert.Empty(h.Requests);
            await store.ReleaseAsync(key, "someone-else");
            Assert.Equal(1, (await c.FlushAsync()).Delivered);
        }
    }

    [Fact]
    public async Task ConcurrentFlushesInOneClientSendOnce()
    {
        using var tmp = new TempDir();
        var store = new DirectoryStore(tmp.Path);
        var ev = new Events();
        var (c, h, ids) = await Deferred(store, ev, 5);
        using (c)
        {
            h.Responder = async (req, body, ct) =>
            {
                await Task.Delay(20, ct);
                return await Fake.Created(req, body, ct);
            };
            var reports = await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => c.FlushAsync()));
            Assert.Equal(5, reports.Sum(r => r.Delivered));
            Assert.Equal(5, h.Count("POST"));
            Assert.Equal(ids.OrderBy(x => x), h.Requests.Select(r => JsonNode.Parse(r.Body!)!["task_id"]!.GetValue<string>()).OrderBy(x => x));
            Assert.Empty(await store.ListAsync());
        }
    }

    [Fact]
    public async Task BackgroundFlusherDeliversAfterDeferralAndStopsOnDispose()
    {
        var store = new MemoryStore();
        var ev = new Events();
        var h = new Fake(Fake.Status(503, ""));
        var c = EnqueueTests.Client(h, store, ev, RetryOptions.None, configure: o =>
        {
            o.AutoFlush = true;
            o.PollInterval = TimeSpan.Zero;
        });
        var r = await c.EnqueueAsync("q", new TaskCreate { Path = "/x" });
        Assert.Equal(EnqueueStatus.Deferred, r.Status);
        h.Responder = Fake.Created;
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (ev.Delivered.IsEmpty && DateTime.UtcNow < deadline) await Task.Delay(50);
        Assert.Equal(r.TaskId, Assert.Single(ev.Delivered).Info.TaskId);
        Assert.Empty(store.Records);

        await c.DisposeAsync();
        // Stopped: a new record is not picked up.
        var rec = FallbackRecord.Create(Base, "q", "later", new Dictionary<string, object?> { ["task_id"] = "later", ["path"] = "/x" }, null,
            DateTimeOffset.UtcNow, DateTimeOffset.UtcNow, false, 1, "x");
        await store.PutAsync(rec.Key, rec.Serialize());
        var posts = h.Count("POST");
        await Task.Delay(1500);
        Assert.Equal(posts, h.Count("POST"));
        c.Dispose(); // idempotent
    }

    [Fact]
    public async Task FlushWorksAfterStoppingTheFlusher()
    {
        var store = new MemoryStore();
        var ev = new Events();
        var h = new Fake(Fake.Throw(Fake.Refused));
        using var c = EnqueueTests.Client(h, store, ev, RetryOptions.None, configure: o => o.AutoFlush = true);
        await c.StopFlusherAsync();
        await c.StopFlusherAsync(); // idempotent
        Assert.Equal(EnqueueStatus.Deferred, (await c.EnqueueAsync("q", new TaskCreate { Path = "/x" })).Status);
        h.Responder = Fake.Created;
        await Task.Delay(1500);
        Assert.Single(store.Records); // no background pass after stopping
        Assert.Equal(1, (await c.FlushAsync()).Delivered);
        Assert.Empty(store.Records);
    }

    [Fact]
    public async Task BackgroundFlusherRunsAtStartupAndBacksOff()
    {
        var store = new MemoryStore();
        var rec = FallbackRecord.Create(Base, "q", "boot", new Dictionary<string, object?> { ["task_id"] = "boot", ["path"] = "/x" }, null,
            DateTimeOffset.UtcNow, DateTimeOffset.UtcNow, false, 1, "x");
        await store.PutAsync(rec.Key, rec.Serialize());
        var ev = new Events();
        var h = new Fake(Fake.Status(503, ""));
        using var c = EnqueueTests.Client(h, store, ev, RetryOptions.None, configure: o =>
        {
            o.AutoFlush = true;
            o.PollInterval = TimeSpan.FromSeconds(30);
        });
        // Startup pass, then 1s and 2s backoff: ~3 attempts in 2.5s, not dozens.
        await Task.Delay(2500);
        var posts = h.Count("POST");
        Assert.InRange(posts, 2, 3);
        h.Responder = Fake.Created;
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (ev.Delivered.IsEmpty && DateTime.UtcNow < deadline) await Task.Delay(50);
        Assert.Equal("boot", Assert.Single(ev.Delivered).Info.TaskId);
    }

    [Fact]
    public void OptionsAreValidated()
    {
        Assert.Throws<ArgumentException>(() => new PushqClient(new PushqClientOptions { Fallback = new FallbackOptions() }));
        Assert.Throws<ArgumentOutOfRangeException>(() => new PushqClient(new PushqClientOptions
        {
            Fallback = new FallbackOptions { Store = new MemoryStore(), MaxAge = TimeSpan.Zero },
        }));
        var d = new FallbackOptions();
        Assert.Equal(TimeSpan.FromHours(24), d.MaxAge);
        Assert.Equal(TimeSpan.FromSeconds(60), d.PollInterval);
        Assert.Equal(TimeSpan.FromMinutes(50), d.DedupCheckAfter);
        Assert.True(d.AutoFlush);
    }

    [Fact]
    public async Task CallbackExceptionsAreIgnored()
    {
        var store = new MemoryStore();
        var h = new Fake(Fake.Status(503, ""));
        using var c = new PushqClient(new PushqClientOptions
        {
            BaseUrl = Base,
            HttpClient = new HttpClient(h),
            Retry = RetryOptions.None,
            Fallback = new FallbackOptions
            {
                Store = store,
                AutoFlush = false,
                OnDeferred = (_, _) => throw new InvalidOperationException("boom"),
                OnDelivered = (_, _, _) => throw new InvalidOperationException("boom"),
            },
        });
        Assert.Equal(EnqueueStatus.Deferred, (await c.EnqueueAsync("q", new TaskCreate { Path = "/x" })).Status);
        h.Responder = Fake.Created;
        Assert.Equal(1, (await c.FlushAsync()).Delivered);
    }
}

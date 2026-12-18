using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Pushq.S3;
using Xunit;

namespace Pushq.Tests;

/// <summary>An in-process proxy in front of the real server: forwards, answers 503, or forwards creates but answers 502.</summary>
internal sealed class Proxy : DelegatingHandler
{
    public enum Modes
    {
        Forward,
        Down,
        LoseCreates,
    }

    public volatile Modes Mode;
    public readonly ConcurrentQueue<(string Method, string Path, string? Body)> Requests = new();

    public Proxy(Modes mode) : base(new HttpClientHandler()) => Mode = mode;

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage req, CancellationToken ct)
    {
        var body = req.Content == null ? null : await req.Content.ReadAsStringAsync(ct);
        Requests.Enqueue((req.Method.Method, req.RequestUri!.AbsolutePath, body));
        var mode = Mode;
        if (mode == Modes.Down)
            return new HttpResponseMessage(HttpStatusCode.ServiceUnavailable) { Content = new StringContent("<html>maintenance</html>") };
        var resp = await base.SendAsync(req, ct);
        if (mode == Modes.LoseCreates && req.Method == HttpMethod.Post && req.RequestUri.AbsolutePath.EndsWith("/tasks"))
        {
            resp.Dispose();
            return new HttpResponseMessage(HttpStatusCode.BadGateway) { Content = new StringContent("<html>bad gateway</html>") };
        }
        return resp;
    }

    public int Posts(string taskId) => Requests.Count(r => r.Method == "POST" && r.Body != null && SentIds(r.Body).Contains(taskId));

    private static IEnumerable<string> SentIds(string body)
    {
        var n = JsonNode.Parse(body);
        if (n?["tasks"] is JsonArray a) return a.Select(t => t!["task_id"]!.GetValue<string>());
        return n?["task_id"] is JsonValue v ? new[] { v.GetValue<string>() } : Array.Empty<string>();
    }
}

public class FallbackIntegrationTests : IClassFixture<PushqServer>, IDisposable
{
    private readonly PushqServer _server;
    private readonly PushqClient _admin;
    private readonly List<IDisposable> _cleanup = new();

    public FallbackIntegrationTests(PushqServer server)
    {
        _server = server;
        _admin = new PushqClient(server.BaseUrl == "" ? "http://unused" : server.BaseUrl);
    }

    public void Dispose()
    {
        foreach (var d in _cleanup) d.Dispose();
        _admin.Dispose();
    }

    private IFallbackStore DirStore()
    {
        var tmp = new TempDir();
        _cleanup.Add(tmp);
        return new DirectoryStore(tmp.Path);
    }

    private async Task<IFallbackStore> S3StoreAsync()
    {
        var s3 = S3Env.Client();
        _cleanup.Add(s3);
        return new S3Store(s3, await S3Env.NewBucketAsync(s3), new S3StoreOptions { Prefix = "e2e/" + Guid.NewGuid().ToString("N") });
    }

    private PushqClient Client(Proxy proxy, IFallbackStore store, Events ev) => new(new PushqClientOptions
    {
        BaseUrl = _server.BaseUrl,
        HttpClient = new HttpClient(proxy),
        Retry = ClientTests.FastRetry,
        Fallback = ev.Options(store),
    });

    // A paused queue, so the server doesn't try to deliver.
    private async Task<string> QueueAsync(string name)
    {
        var q = name + "-" + Guid.NewGuid().ToString("N").Substring(0, 8);
        await _admin.UpsertQueueAsync(q, new QueueConfig { Target = new Target { BaseUrl = "http://127.0.0.1:9" } });
        await _admin.PauseQueueAsync(q);
        return q;
    }

    private async Task<List<string>> TaskIdsAsync(string queue)
        => (await _admin.ListTasksAsync(queue, new ListTasksOptions { PageSize = 1000 })).Items.Select(t => t.Id).ToList();

    [IntegrationFact]
    public Task OutageWithDirectoryStore() => Outage(DirStore());

    [S3IntegrationFact]
    public async Task OutageWithS3Store() => await Outage(await S3StoreAsync());

    private async Task Outage(IFallbackStore store)
    {
        var queue = await QueueAsync("fb-outage");
        var proxy = new Proxy(Proxy.Modes.Down);
        var ev = new Events();
        using var c = Client(proxy, store, ev);
        var r = await c.EnqueueAsync(queue, new TaskCreate { Path = "/x", JsonBody = new { n = 1 } });
        Assert.Equal(EnqueueStatus.Deferred, r.Status);
        Assert.Equal(1, await c.PendingCountAsync());
        var rec = JsonNode.Parse((await store.GetAsync(FallbackRecord.KeyFor(_server.BaseUrl, queue, r.TaskId)))!)!;
        Assert.Equal(r.TaskId, rec["task_id"]!.GetValue<string>());

        proxy.Mode = Proxy.Modes.Forward;
        var report = await c.FlushAsync();
        Assert.Equal((1, 0, 0), (report.Delivered, report.Dropped, report.Remaining));
        Assert.Equal(0, await c.PendingCountAsync());
        Assert.Equal(new[] { r.TaskId }, await TaskIdsAsync(queue));
        Assert.False(Assert.Single(ev.Delivered).AlreadyExisted);
    }

    [IntegrationFact]
    public Task LostResponseWithDirectoryStore() => LostResponse(DirStore());

    [S3IntegrationFact]
    public async Task LostResponseWithS3Store() => await LostResponse(await S3StoreAsync());

    private async Task LostResponse(IFallbackStore store)
    {
        var queue = await QueueAsync("fb-lost");
        var proxy = new Proxy(Proxy.Modes.LoseCreates);
        var ev = new Events();
        using var c = Client(proxy, store, ev);
        var r = await c.EnqueueAsync(queue, new TaskCreate { Path = "/x" });
        Assert.Equal(EnqueueStatus.Deferred, r.Status);
        var key = FallbackRecord.KeyFor(_server.BaseUrl, queue, r.TaskId);
        Assert.True(JsonNode.Parse((await store.GetAsync(key))!)!["may_have_applied"]!.GetValue<bool>());

        proxy.Mode = Proxy.Modes.Forward;
        var report = await c.FlushAsync();
        Assert.Equal(1, report.Delivered);
        var d = Assert.Single(ev.Delivered);
        Assert.True(d.AlreadyExisted);
        Assert.Equal(r.TaskId, d.Task!.Id);
        Assert.Equal(new[] { r.TaskId }, await TaskIdsAsync(queue));
        Assert.Equal(0, await c.PendingCountAsync());
    }

    [IntegrationFact]
    public Task TwoClientsShareAStoreWithDirectoryStore() => TwoClients(DirStore());

    [S3IntegrationFact]
    public async Task TwoClientsShareAStoreWithS3Store() => await TwoClients(await S3StoreAsync());

    private async Task TwoClients(IFallbackStore store)
    {
        var queue = await QueueAsync("fb-two");
        var pa = new Proxy(Proxy.Modes.Down);
        var pb = new Proxy(Proxy.Modes.Forward);
        var ea = new Events();
        var eb = new Events();
        using var a = Client(pa, store, ea);
        using var b = Client(pb, store, eb);
        var ids = new List<string>();
        for (var i = 0; i < 8; i++) ids.Add((await a.EnqueueAsync(queue, new TaskCreate { Path = "/x" + i })).TaskId);
        var batch = await a.EnqueueTasksAsync(queue, new[] { new TaskCreate { Path = "/b1" }, new TaskCreate { Path = "/b2" } });
        Assert.All(batch, x => Assert.Equal(EnqueueStatus.Deferred, x.Status));
        ids.AddRange(batch.Select(x => x.TaskId));
        Assert.Equal(10, await a.PendingCountAsync());
        var sentWhileDown = ids.ToDictionary(id => id, id => pa.Posts(id));

        pa.Mode = Proxy.Modes.Forward;
        var reports = await Task.WhenAll(a.FlushAsync(), b.FlushAsync());
        Assert.Equal(10, reports.Sum(x => x.Delivered));
        Assert.Equal(0, await b.PendingCountAsync());
        Assert.Equal(ids.OrderBy(x => x), (await TaskIdsAsync(queue)).OrderBy(x => x));
        foreach (var id in ids) Assert.Equal(1, pa.Posts(id) - sentWhileDown[id] + pb.Posts(id)); // sent exactly once
        Assert.All(ea.Delivered.Concat(eb.Delivered), d => Assert.False(d.AlreadyExisted));
    }

    [IntegrationFact]
    public Task FixtureRecordWithDirectoryStore() => FixtureRecord(DirStore());

    [S3IntegrationFact]
    public async Task FixtureRecordWithS3Store() => await FixtureRecord(await S3StoreAsync());

    // A record written by another SDK (the shared fixture) is delivered with its fields.
    private async Task FixtureRecord(IFallbackStore store)
    {
        var rec = (JsonObject)JsonNode.Parse(FallbackFixtures.Record)!;
        var queue = "fixture-" + Guid.NewGuid().ToString("N").Substring(0, 8) + "/welcome";
        var taskId = Uuid7.NewString();
        rec["base_url"] = _server.BaseUrl;
        rec["queue"] = queue;
        rec["task_id"] = taskId;
        rec["saved_at"] = FallbackRecord.Time(DateTimeOffset.UtcNow.AddHours(-1)); // within max_age, past the dedup check
        var request = rec["request"]!.AsObject();
        request["task_id"] = taskId;
        // Keep the fixture's times of day, moved to the future so the task is pending.
        var schedule = DateTimeOffset.Parse(request["schedule_time"]!.GetValue<string>());
        var expires = DateTimeOffset.Parse(request["expires_at"]!.GetValue<string>());
        var days = Math.Max(0, (int)Math.Ceiling((DateTimeOffset.UtcNow.AddHours(1) - schedule).TotalDays));
        schedule = schedule.AddDays(days);
        expires = expires.AddDays(days);
        request["schedule_time"] = FallbackRecord.Time(schedule);
        request["expires_at"] = FallbackRecord.Time(expires);
        var key = FallbackRecord.KeyFor(_server.BaseUrl, queue, taskId);
        await store.PutAsync(key, Encoding.UTF8.GetBytes(rec.ToJsonString()));

        var proxy = new Proxy(Proxy.Modes.Forward);
        var ev = new Events();
        using var c = Client(proxy, store, ev);
        var report = await c.FlushAsync();
        Assert.Equal(1, report.Delivered);
        Assert.Equal(1, proxy.Requests.Count(r => r.Method == "GET")); // dedup check (may_have_applied, saved an hour ago)
        Assert.Empty(await store.ListAsync());

        var q = await _admin.GetQueueAsync(queue);
        Assert.Equal(10, q.RateLimits.MaxDispatchesPerSecond);
        Assert.Equal("https://app.example.com", q.Target.BaseUrl);
        var t = await _admin.GetTaskAsync(queue, taskId, TaskView.Full);
        Assert.Equal("/hooks/send-welcome", t.Url); // resolved against the queue target at dispatch
        Assert.Equal("POST", t.Method);
        Assert.Equal("signup", t.Headers!["X-Source"]);
        Assert.True(JsonNode.DeepEquals(JsonNode.Parse("{\"user_id\":42,\"plan\":\"pro\"}"),
            JsonNode.Parse(Convert.FromBase64String(t.BodyBase64!))));
        Assert.Equal(schedule, t.ScheduleTime);
        Assert.Equal(expires, t.ExpiresAt);
        Assert.Equal(-1, t.Retry!.MaxAttempts);
        Assert.Equal(TaskState.Pending, t.State);
    }
}

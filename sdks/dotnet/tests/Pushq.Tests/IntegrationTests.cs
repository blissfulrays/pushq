using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace Pushq.Tests;

/// <summary>Runs only when PUSHQ_BIN points at a built pushq binary.</summary>
public sealed class IntegrationFactAttribute : FactAttribute
{
    public IntegrationFactAttribute()
    {
        if (string.IsNullOrEmpty(Environment.GetEnvironmentVariable("PUSHQ_BIN")))
            Skip = "PUSHQ_BIN not set; skipping integration tests";
    }
}

public sealed class PushqServer : IAsyncLifetime
{
    private Process? _proc;
    public string BaseUrl { get; private set; } = "";

    public async Task InitializeAsync()
    {
        var bin = Environment.GetEnvironmentVariable("PUSHQ_BIN");
        if (string.IsNullOrEmpty(bin)) return;
        var port = FreePort();
        BaseUrl = $"http://127.0.0.1:{port}";
        _proc = Process.Start(new ProcessStartInfo(bin, $"dev --memory --listen 127.0.0.1:{port}")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        })!;
        _proc.OutputDataReceived += (_, _) => { };
        _proc.ErrorDataReceived += (_, _) => { };
        _proc.BeginOutputReadLine();
        _proc.BeginErrorReadLine();

        using var http = new HttpClient();
        var deadline = DateTime.UtcNow.AddSeconds(15);
        while (true)
        {
            try
            {
                if ((await http.GetAsync(BaseUrl + "/healthz")).IsSuccessStatusCode) return;
            }
            catch (HttpRequestException)
            {
            }
            if (DateTime.UtcNow > deadline) throw new TimeoutException("pushq did not start");
            await Task.Delay(100);
        }
    }

    public Task DisposeAsync()
    {
        try
        {
            if (_proc is { HasExited: false }) _proc.Kill();
        }
        catch (InvalidOperationException)
        {
        }
        _proc?.Dispose();
        return Task.CompletedTask;
    }

    internal static int FreePort()
    {
        var l = new TcpListener(IPAddress.Loopback, 0);
        l.Start();
        var port = ((IPEndPoint)l.LocalEndpoint).Port;
        l.Stop();
        return port;
    }
}

public class IntegrationTests : IClassFixture<PushqServer>, IDisposable
{
    private readonly PushqClient _client;
    private readonly PushqServer _server;
    private readonly HttpListener _receiver = new();
    private readonly ConcurrentQueue<(Dictionary<string, string> Headers, byte[] Body)> _received = new();
    private readonly string _receiverUrl = "";

    public IntegrationTests(PushqServer server)
    {
        _server = server;
        _client = new PushqClient(server.BaseUrl == "" ? "http://unused" : server.BaseUrl);
        if (server.BaseUrl == "") return;
        _receiverUrl = $"http://127.0.0.1:{PushqServer.FreePort()}";
        _receiver.Prefixes.Add(_receiverUrl + "/");
        _receiver.Start();
        _ = Task.Run(async () =>
        {
            while (_receiver.IsListening)
            {
                HttpListenerContext ctx;
                try
                {
                    ctx = await _receiver.GetContextAsync();
                }
                catch (Exception)
                {
                    return; // listener stopped
                }
                using var ms = new MemoryStream();
                await ctx.Request.InputStream.CopyToAsync(ms);
                var headers = ctx.Request.Headers.AllKeys.Where(k => k != null)
                    .ToDictionary(k => k!, k => ctx.Request.Headers[k]!, StringComparer.OrdinalIgnoreCase);
                _received.Enqueue((headers, ms.ToArray()));
                ctx.Response.StatusCode = 200;
                ctx.Response.Close();
            }
        });
    }

    public void Dispose()
    {
        if (_receiver.IsListening) _receiver.Stop();
        _client.Dispose();
    }

    private static async Task WaitFor(Func<Task<bool>> cond, string what)
    {
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (!await cond())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("timed out waiting for " + what);
            await Task.Delay(50);
        }
    }

    [IntegrationFact]
    public async Task FullLifecycleWithSignedDeliveryInFolderQueue()
    {
        const string secret = "whsec_dGVzdC1zZWNyZXQ=";
        const string queue = "dotnet/e2e";

        var q = await _client.UpsertQueueAsync(queue, new QueueConfig
        {
            RateLimits = new RateLimits { MaxDispatchesPerSecond = 50 },
            Retry = new RetryConfig { MaxAttempts = 3, MinBackoffSeconds = 0.05 },
            Target = new Target { BaseUrl = _receiverUrl, SigningSecret = secret },
        });
        Assert.Equal(queue, q.Name);
        Assert.True(q.Target.HasSigningSecret);
        Assert.Equal(QueueState.Running, q.State);

        var task = await _client.CreateTaskAsync(queue, new TaskCreate
        {
            TaskId = "dotnet-task-1", Path = "/hook", JsonBody = new { n = 42 },
        });
        Assert.Equal("dotnet-task-1", task.Id);
        Assert.Equal(TaskState.Pending, task.State);

        // Delivered, signed and verifiable with the SDK's own helper.
        await WaitFor(() => Task.FromResult(!_received.IsEmpty), "delivery");
        _received.TryPeek(out var delivery);
        var id = Webhooks.VerifySignature(secret, delivery.Headers, delivery.Body);
        Assert.Equal("dotnet/e2e/dotnet-task-1", id);
        Assert.Equal(42, JsonDocument.Parse(delivery.Body).RootElement.GetProperty("n").GetInt32());
        Assert.Equal(queue, delivery.Headers["X-Pushq-Queue"]);

        await WaitFor(async () => (await _client.GetTaskAsync(queue, "dotnet-task-1")).State == TaskState.Succeeded, "succeeded");
        var attempts = await _client.ListAttemptsAsync(queue, "dotnet-task-1");
        Assert.Single(attempts);
        Assert.Equal(200, attempts[0].ResponseStatus);

        var full = await _client.GetTaskAsync(queue, "dotnet-task-1", TaskView.Full);
        Assert.Equal(@"{""n"":42}", Encoding.UTF8.GetString(full.Body!));

        // Dedup: the same ID is rejected while it's reserved.
        var dup = await Assert.ThrowsAsync<PushqException>(() =>
            _client.CreateTaskAsync(queue, new TaskCreate { TaskId = "dotnet-task-1", Path = "/hook" }));
        Assert.Equal("already_exists", dup.Code);
        Assert.Equal(409, dup.Status);
    }

    [IntegrationFact]
    public async Task BatchPauseListPurgeAndDelete()
    {
        const string queue = "dotnet/batch";
        await _client.UpsertQueueAsync(queue, new QueueConfig { Target = new Target { BaseUrl = _receiverUrl } });
        await _client.PauseQueueAsync(queue);

        var results = await _client.CreateTasksAsync(queue, new[]
        {
            new TaskCreate { TaskId = "a", Path = "/x", Delay = TimeSpan.FromHours(1) },
            new TaskCreate { TaskId = "b", Path = "/x", Delay = TimeSpan.FromHours(1) },
            new TaskCreate { TaskId = "a", Path = "/x" },
        });
        Assert.Equal(3, results.Count);
        Assert.NotNull(results[0].Task);
        Assert.NotNull(results[1].Task);
        Assert.Equal("already_exists", results[2].Error?.Code);

        var page = await _client.ListTasksAsync(queue, new ListTasksOptions { PageSize = 1 });
        Assert.Single(page.Items);
        Assert.NotNull(page.NextPageToken);
        var next = await _client.ListTasksAsync(queue, new ListTasksOptions { PageSize = 1, PageToken = page.NextPageToken });
        Assert.Single(next.Items);
        Assert.NotEqual(page.Items[0].Id, next.Items[0].Id);

        var stats = await _client.GetQueueStatsAsync(queue);
        Assert.Equal(2, stats.ScheduledFuture); // both are an hour out
        Assert.Equal("paused", stats.State);

        var folder = await _client.ListQueuesAsync(new ListQueuesOptions { NamePrefix = "dotnet/" });
        Assert.Contains(folder.Items, x => x.Name == queue);

        var patched = await _client.PatchQueueAsync(queue, new QueuePatch { State = QueueState.Running, RateLimits = new RateLimits { MaxConcurrentDispatches = 7 } });
        Assert.Equal(QueueState.Running, patched.State);
        Assert.Equal(7, patched.RateLimits.MaxConcurrentDispatches);

        var purged = await _client.PurgeQueueAsync(queue);
        Assert.NotNull(purged.PurgedAt);
        var missing = await Assert.ThrowsAsync<PushqException>(() => _client.GetTaskAsync(queue, "a"));
        Assert.Equal("not_found", missing.Code);

        await _client.DeleteQueueAsync(queue);
        var gone = await Assert.ThrowsAsync<PushqException>(() => _client.GetQueueAsync(queue));
        Assert.Equal(404, gone.Status);
    }

    [IntegrationFact]
    public async Task RateLimitOverrideRetryAfterSettingsAndExpiry()
    {
        const string queue = "dotnet/throttle";
        var q = await _client.UpsertQueueAsync(queue, new QueueConfig
        {
            RateLimits = new RateLimits { MaxDispatchesPerHour = 500, MinDispatchesPerHour = 50, OverrideDurationSeconds = 21600 },
            Retry = new RetryConfig { MaxCooldownSeconds = 3600, RetryAfterCountsAsAttempt = false, MaxRetryAfterRetries = 100 },
            Target = new Target { BaseUrl = _receiverUrl },
        });
        await _client.PauseQueueAsync(queue); // keep the tasks below undelivered
        Assert.Equal(50, q.RateLimits.MinDispatchesPerHour);
        Assert.Equal(21600, q.RateLimits.OverrideDurationSeconds);
        Assert.Equal(3600, q.Retry.MaxCooldownSeconds);
        Assert.False(q.Retry.RetryAfterCountsAsAttempt);
        Assert.Equal(100, q.Retry.MaxRetryAfterRetries);
        Assert.Null(q.RateLimitOverride);
        Assert.Null(q.CooldownUntil);
        Assert.Equal(500, q.EffectiveRateLimits?.MaxDispatchesPerHour);

        var set = await _client.PatchQueueAsync(queue, new QueuePatch
        {
            RateLimitOverride = new RateLimitOverride { MaxDispatchesPerHour = 250, ExpiresInSeconds = 3600 },
        });
        Assert.NotNull(set.RateLimitOverride);
        Assert.Equal(250, set.RateLimitOverride!.MaxDispatchesPerHour);
        Assert.Equal("api", set.RateLimitOverride.Source);
        Assert.NotNull(set.RateLimitOverride.ExpiresAt);
        Assert.Equal(250, set.EffectiveRateLimits?.MaxDispatchesPerHour);
        Assert.Equal(500, set.RateLimits.MaxDispatchesPerHour);

        // A patch without the override leaves it alone; ClearRateLimitOverride removes it.
        var kept = await _client.PatchQueueAsync(queue, new QueuePatch { RateLimits = new RateLimits { MaxConcurrentDispatches = 5 } });
        Assert.NotNull(kept.RateLimitOverride);
        var cleared = await _client.PatchQueueAsync(queue, new QueuePatch { ClearRateLimitOverride = true });
        Assert.Null(cleared.RateLimitOverride);
        Assert.Equal(500, cleared.EffectiveRateLimits?.MaxDispatchesPerHour);

        var expiresAt = DateTimeOffset.UtcNow.AddHours(2);
        var t1 = await _client.CreateTaskAsync(queue, new TaskCreate { Path = "/x", ExpiresAt = expiresAt });
        Assert.NotNull(t1.ExpiresAt);
        Assert.True((t1.ExpiresAt!.Value - expiresAt).Duration() < TimeSpan.FromSeconds(1));
        Assert.Equal(0, t1.RetryAfterRetries);
        var t2 = await _client.CreateTaskAsync(queue, new TaskCreate { Path = "/x", ExpireAfter = TimeSpan.FromHours(1) });
        Assert.NotNull(t2.ExpiresAt);
        var batch = await _client.CreateTasksAsync(queue, new[] { new TaskCreate { Path = "/x", ExpireAfter = TimeSpan.FromMinutes(10) } });
        Assert.NotNull(batch[0].Task?.ExpiresAt);

        var expired = await _client.ListTasksAsync(queue, new ListTasksOptions { State = TaskState.Expired });
        Assert.Empty(expired.Items);
        var stats = await _client.GetQueueStatsAsync(queue);
        Assert.Equal(0, stats.Expired);

        await _client.DeleteQueueAsync(queue);
    }

    private static readonly RetryOptions QuickRetry = new() { InitialDelay = TimeSpan.FromMilliseconds(20), MaxElapsed = TimeSpan.FromSeconds(10) };

    [IntegrationFact]
    public async Task LostCreateResponseIsRetriedWithoutADuplicate()
    {
        const string queue = "dotnet-lost-response";
        await _client.UpsertQueueAsync(queue, new QueueConfig { Target = new Target { BaseUrl = _receiverUrl } });
        await _client.PauseQueueAsync(queue);

        // The first create reaches pushq, but the SDK gets a 502 instead of the response.
        using var proxy = new LossyProxy(_server.BaseUrl, req => req.HttpMethod == "POST" && req.RawUrl!.EndsWith("/tasks"));
        using var viaProxy = new PushqClient(new PushqClientOptions { BaseUrl = proxy.Url, Retry = QuickRetry });
        var task = await viaProxy.CreateTaskAsync(queue, new TaskCreate { Path = "/x", JsonBody = new { n = 1 } });

        Assert.Equal(1, proxy.Dropped);
        Assert.Equal(queue, task.Queue);
        Assert.Matches("^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$", task.Id);
        var all = await _client.ListTasksAsync(queue);
        Assert.Equal(task.Id, Assert.Single(all.Items).Id);

        // Same for a batch: the retry's already_exists items come back as tasks.
        proxy.DropNext(req => req.RawUrl!.EndsWith("/tasks:batch"));
        var batch = await viaProxy.CreateTasksAsync(queue, new[] { new TaskCreate { Path = "/a" }, new TaskCreate { TaskId = "dotnet-b", Path = "/b" } });
        Assert.Equal(2, proxy.Dropped);
        Assert.All(batch, r => Assert.Null(r.Error));
        Assert.Equal("dotnet-b", batch[1].Task?.Id);
        Assert.Equal(3, (await _client.ListTasksAsync(queue)).Items.Count);

        await _client.DeleteQueueAsync(queue);
    }

    [IntegrationFact]
    public async Task DroppedConnectionsAreRetried()
    {
        const string queue = "dotnet-dropped-connections";
        await _client.UpsertQueueAsync(queue, new QueueConfig { Target = new Target { BaseUrl = _receiverUrl } });
        await _client.PauseQueueAsync(queue);

        using var proxy = new FlakyTcpProxy(new Uri(_server.BaseUrl), dropFirst: 2);
        using var viaProxy = new PushqClient(new PushqClientOptions { BaseUrl = proxy.Url, Retry = QuickRetry });
        var task = await viaProxy.CreateTaskAsync(queue, new TaskCreate { Path = "/x" });
        Assert.True(proxy.Accepted >= 3, $"accepted {proxy.Accepted}");
        Assert.Equal(task.Id, Assert.Single((await _client.ListTasksAsync(queue)).Items).Id);

        await _client.DeleteQueueAsync(queue);
    }
}

// Forwards HTTP requests to pushq. A request matching the drop rule is forwarded,
// but its response is discarded and the caller gets a 502 (a lost response).
internal sealed class LossyProxy : IDisposable
{
    private readonly HttpListener _listener = new();
    private readonly HttpClient _upstream = new();
    private readonly string _target;
    private Func<HttpListenerRequest, bool>? _drop;
    private int _dropped;

    public LossyProxy(string target, Func<HttpListenerRequest, bool> dropFirst)
    {
        _target = target;
        _drop = dropFirst;
        Url = $"http://127.0.0.1:{PushqServer.FreePort()}";
        _listener.Prefixes.Add(Url + "/");
        _listener.Start();
        _ = Task.Run(Loop);
    }

    public string Url { get; }
    public int Dropped => Volatile.Read(ref _dropped);

    public void DropNext(Func<HttpListenerRequest, bool> rule) => Volatile.Write(ref _drop, rule);

    private async Task Loop()
    {
        while (_listener.IsListening)
        {
            HttpListenerContext ctx;
            try
            {
                ctx = await _listener.GetContextAsync();
            }
            catch (Exception)
            {
                return;
            }
            try
            {
                await Forward(ctx);
            }
            catch (Exception)
            {
                ctx.Response.Abort();
            }
        }
    }

    private async Task Forward(HttpListenerContext ctx)
    {
        using var ms = new MemoryStream();
        await ctx.Request.InputStream.CopyToAsync(ms);
        using var req = new HttpRequestMessage(new HttpMethod(ctx.Request.HttpMethod), _target + ctx.Request.RawUrl);
        var auth = ctx.Request.Headers["Authorization"];
        if (auth != null) req.Headers.TryAddWithoutValidation("Authorization", auth);
        if (ms.Length > 0)
        {
            req.Content = new ByteArrayContent(ms.ToArray());
            req.Content.Headers.TryAddWithoutValidation("Content-Type", ctx.Request.ContentType ?? "application/json");
        }
        using var resp = await _upstream.SendAsync(req);
        var body = await resp.Content.ReadAsByteArrayAsync();

        var rule = Volatile.Read(ref _drop);
        if (rule != null && rule(ctx.Request) && Interlocked.CompareExchange(ref _drop, null, rule) == rule)
        {
            Interlocked.Increment(ref _dropped);
            ctx.Response.StatusCode = 502;
            body = Encoding.UTF8.GetBytes("<html>502 Bad Gateway</html>");
            ctx.Response.ContentType = "text/html";
        }
        else
        {
            ctx.Response.StatusCode = (int)resp.StatusCode;
            if (resp.Content.Headers.ContentType != null) ctx.Response.ContentType = resp.Content.Headers.ContentType.ToString();
        }
        ctx.Response.ContentLength64 = body.Length;
        await ctx.Response.OutputStream.WriteAsync(body);
        ctx.Response.Close();
    }

    public void Dispose()
    {
        if (_listener.IsListening) _listener.Stop();
        _listener.Close();
        _upstream.Dispose();
    }
}

// A TCP proxy to pushq that resets its first connections, then pipes bytes through.
internal sealed class FlakyTcpProxy : IDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly Uri _target;
    private readonly int _dropFirst;
    private int _accepted;

    public FlakyTcpProxy(Uri target, int dropFirst)
    {
        _target = target;
        _dropFirst = dropFirst;
        _listener.Start();
        Url = $"http://127.0.0.1:{((IPEndPoint)_listener.LocalEndpoint).Port}";
        _ = Task.Run(Loop);
    }

    public string Url { get; }
    public int Accepted => Volatile.Read(ref _accepted);

    private async Task Loop()
    {
        while (true)
        {
            TcpClient conn;
            try
            {
                conn = await _listener.AcceptTcpClientAsync();
            }
            catch (Exception)
            {
                return;
            }
            if (Interlocked.Increment(ref _accepted) <= _dropFirst)
            {
                conn.Client.LingerState = new LingerOption(true, 0); // RST, not FIN
                conn.Close();
                continue;
            }
            _ = Task.Run(() => Pipe(conn));
        }
    }

    private async Task Pipe(TcpClient conn)
    {
        using (conn)
        using (var upstream = new TcpClient())
        {
            try
            {
                await upstream.ConnectAsync(_target.Host, _target.Port);
                var a = conn.GetStream();
                var b = upstream.GetStream();
                await Task.WhenAny(a.CopyToAsync(b), b.CopyToAsync(a));
            }
            catch (Exception)
            {
                // connection closed
            }
        }
    }

    public void Dispose() => _listener.Stop();
}

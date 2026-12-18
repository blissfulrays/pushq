using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace Pushq.Tests;

// Request-shape tests against a recording handler: no server needed.
public class ClientTests
{
    internal static readonly RetryOptions FastRetry = new()
    {
        InitialDelay = TimeSpan.FromMilliseconds(1), MaxDelay = TimeSpan.FromMilliseconds(5), MaxElapsed = TimeSpan.FromMilliseconds(200),
    };

    private sealed class Recorder : HttpMessageHandler
    {
        public readonly List<(string Method, string Url, string? Auth, string? Body)> Requests = new();
        public HttpStatusCode Status = HttpStatusCode.OK;
        public string Response = "{}";

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage req, CancellationToken ct)
        {
            var body = req.Content == null ? null : await req.Content.ReadAsStringAsync();
            Requests.Add((req.Method.Method, req.RequestUri!.AbsoluteUri, req.Headers.Authorization?.ToString(), body));
            return new HttpResponseMessage(Status) { Content = new StringContent(Response, Encoding.UTF8, "application/json") };
        }
    }

    // noRetry: tests that compare exact create-task bodies turn retries off, so
    // the client doesn't add a generated task_id (see RetryTests for that).
    private static (PushqClient, Recorder) Client(string? apiKey = "pq_test", bool noRetry = false)
    {
        var rec = new Recorder();
        var client = new PushqClient(new PushqClientOptions
        {
            BaseUrl = "http://pushq.test/",
            ApiKey = apiKey,
            HttpClient = new HttpClient(rec),
            Retry = noRetry ? RetryOptions.None : FastRetry,
        });
        return (client, rec);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("  ")]
    public async Task DefaultsToHostedApi(string? baseUrl)
    {
        Assert.Equal("https://api.pushqueue.dev", PushqClient.DefaultBaseUrl);
        var rec = new Recorder { Status = HttpStatusCode.NoContent, Response = "" };
        var c = new PushqClient(new PushqClientOptions { BaseUrl = baseUrl!, HttpClient = new HttpClient(rec) });
        await c.DeleteQueueAsync("emails");
        Assert.Equal("https://api.pushqueue.dev/v1/queues/emails", rec.Requests.Single().Url);
        Assert.Equal(PushqClient.DefaultBaseUrl, new PushqClientOptions().BaseUrl);
    }

    private const string QueueJson = @"{""name"":""user/instagram"",""state"":""paused"",
        ""rate_limits"":{""max_dispatches_per_second"":5,""max_burst_size"":5,""max_concurrent_dispatches"":10},
        ""retry"":{""max_attempts"":3,""max_retry_duration_seconds"":0,""min_backoff_seconds"":0.1,""max_backoff_seconds"":3600,""max_doublings"":16},
        ""target"":{""base_url"":""https://api.example.com"",""has_signing_secret"":true},
        ""created_at"":""2026-01-02T03:04:05Z"",""updated_at"":""2026-01-02T03:04:06Z""}";

    [Fact]
    public async Task FolderQueueNamesAreOnePathSegment()
    {
        var (c, rec) = Client();
        rec.Response = QueueJson;
        var q = await c.PauseQueueAsync("user/instagram");

        var r = rec.Requests.Single();
        Assert.Equal("POST", r.Method);
        Assert.Equal("http://pushq.test/v1/queues/user%2Finstagram:pause", r.Url);
        Assert.Equal("Bearer pq_test", r.Auth);
        Assert.Equal("user/instagram", q.Name);
        Assert.Equal(QueueState.Paused, q.State);
        Assert.True(q.Target.HasSigningSecret);
        Assert.Equal(10, q.RateLimits.MaxConcurrentDispatches);
        Assert.Equal(new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero), q.CreatedAt);
    }

    [Fact]
    public async Task UpsertSendsOnlySetFieldsInSnakeCase()
    {
        var (c, rec) = Client(apiKey: null);
        rec.Response = QueueJson;
        await c.UpsertQueueAsync("emails", new QueueConfig
        {
            RateLimits = new RateLimits { MaxDispatchesPerSecond = 50 },
            Target = new Target { BaseUrl = "https://api.example.com", SigningSecret = "" },
        });

        var r = rec.Requests.Single();
        Assert.Equal("PUT", r.Method);
        Assert.Null(r.Auth);
        using var doc = JsonDocument.Parse(r.Body!);
        var root = doc.RootElement;
        Assert.Equal(50, root.GetProperty("rate_limits").GetProperty("max_dispatches_per_second").GetDouble());
        Assert.False(root.GetProperty("rate_limits").TryGetProperty("max_burst_size", out _));
        Assert.False(root.TryGetProperty("retry", out _));
        // "" is meaningful (clear the secret) and must be sent.
        Assert.Equal("", root.GetProperty("target").GetProperty("signing_secret").GetString());
    }

    [Fact]
    public async Task PatchSendsLowercaseState()
    {
        var (c, rec) = Client();
        rec.Response = QueueJson;
        await c.PatchQueueAsync("q", new QueuePatch { State = QueueState.Disabled });
        Assert.Equal("PATCH", rec.Requests[0].Method);
        Assert.Equal(@"{""state"":""disabled""}", rec.Requests[0].Body);
    }

    [Fact]
    public async Task CreateTaskEncodesBodyDelayAndJson()
    {
        var (c, rec) = Client(noRetry: true); // exact create-task bodies: no generated task_id
        rec.Status = HttpStatusCode.Created;
        rec.Response = @"{""id"":""t1"",""queue"":""q"",""state"":""pending"",""url"":""/x"",""method"":""POST"",
            ""schedule_time"":""2026-01-02T03:04:05Z"",""created_at"":""2026-01-02T03:04:05Z"",
            ""dispatch_deadline_seconds"":600,""dispatch_count"":0,""response_count"":0}";

        await c.CreateTaskAsync("q", new TaskCreate
        {
            TaskId = "t1", Path = "/x", Body = Encoding.UTF8.GetBytes("hi"),
            Delay = TimeSpan.FromSeconds(90), DispatchDeadline = TimeSpan.FromMinutes(1),
        });
        var t = await c.CreateTaskAsync("q", new TaskCreate { Url = "https://a.example/x", JsonBody = new { n = 42, tags = new[] { "a" } } });

        using (var doc = JsonDocument.Parse(rec.Requests[0].Body!))
        {
            var root = doc.RootElement;
            Assert.Equal("aGk=", root.GetProperty("body_base64").GetString());
            Assert.Equal(90, root.GetProperty("delay_seconds").GetDouble());
            Assert.Equal(60, root.GetProperty("dispatch_deadline_seconds").GetDouble());
        }
        Assert.Equal(@"{""url"":""https://a.example/x"",""json_body"":{""n"":42,""tags"":[""a""]}}", rec.Requests[1].Body);
        Assert.Equal(TaskState.Pending, t.State);
    }

    private const string TaskJson = @"{""id"":""t1"",""queue"":""q"",""state"":""pending"",""url"":""/x"",""method"":""POST"",
        ""schedule_time"":""2026-01-02T03:04:05Z"",""created_at"":""2026-01-02T03:04:05Z"",
        ""dispatch_deadline_seconds"":600,""dispatch_count"":0,""response_count"":0}";

    public enum Plan { Pro }

    public sealed class SendDm
    {
        [System.Text.Json.Serialization.JsonPropertyName("account_id")] public long AccountId { get; set; }
        public string Text { get; set; } = "";
        public Plan Plan { get; set; }
        public string? Note { get; set; }
    }

    [Fact]
    public async Task TypedJsonBodyIsSerializedAsTheModel()
    {
        var (c, rec) = Client(noRetry: true); // exact create-task bodies: no generated task_id
        rec.Status = HttpStatusCode.Created;
        rec.Response = TaskJson;
        object body = new SendDm { AccountId = 42, Text = "hi", Plan = Plan.Pro };
        await c.CreateTaskAsync("q", new TaskCreate { Url = "https://a.example/x", JsonBody = body });
        // Runtime type, STJ defaults: attributes honoured, nulls kept, enums as numbers.
        Assert.Equal(@"{""url"":""https://a.example/x"",""json_body"":{""account_id"":42,""Text"":""hi"",""Plan"":0,""Note"":null}}", rec.Requests[0].Body);
    }

    [Fact]
    public async Task JsonBodyUsesTheConfiguredSerializerOptions()
    {
        var rec = new Recorder();
        var c = new PushqClient(new PushqClientOptions
        {
            BaseUrl = "http://pushq.test", HttpClient = new HttpClient(rec),
            Retry = RetryOptions.None, // exact body below: no generated task_id
            JsonBodySerializerOptions = new JsonSerializerOptions(JsonSerializerDefaults.Web),
        });
        rec.Status = HttpStatusCode.Created;
        rec.Response = TaskJson;
        await c.CreateTaskAsync("q", new TaskCreate { Url = "https://a.example/x", JsonBody = new SendDm { AccountId = 1, Text = "hi" } });
        Assert.Equal(@"{""url"":""https://a.example/x"",""json_body"":{""account_id"":1,""text"":""hi"",""plan"":0,""note"":null}}", rec.Requests[0].Body);
    }

    [Fact]
    public async Task CreateQueueIsSentOnTasksAndBatches()
    {
        var (c, rec) = Client(noRetry: true); // exact create-task bodies: no generated task_id
        rec.Status = HttpStatusCode.Created;
        rec.Response = TaskJson;
        var cfg = new QueueConfig { RateLimits = new RateLimits { MaxDispatchesPerSecond = 10 } };
        await c.CreateTaskAsync("q", new TaskCreate { Path = "/p", CreateQueue = cfg });
        await c.CreateTaskAsync("q", new TaskCreate { Path = "/p", CreateQueue = new QueueConfig() });
        Assert.Equal(@"{""path"":""/p"",""create_queue"":{""rate_limits"":{""max_dispatches_per_second"":10}}}", rec.Requests[0].Body);
        Assert.Equal(@"{""path"":""/p"",""create_queue"":{}}", rec.Requests[1].Body);

        rec.Status = HttpStatusCode.OK;
        rec.Response = @"{""results"":[]}";
        await c.CreateTasksAsync("q", new[] { new TaskCreate { Path = "/p" } }, cfg);
        Assert.Equal(@"{""tasks"":[{""path"":""/p""}],""create_queue"":{""rate_limits"":{""max_dispatches_per_second"":10}}}", rec.Requests[2].Body);

        await Assert.ThrowsAsync<ArgumentException>(() =>
            c.CreateTasksAsync("q", new[] { new TaskCreate { Path = "/p", CreateQueue = cfg } }));
    }

    [Fact]
    public async Task CreateQueueSendsHourlyRateLimit()
    {
        var (c, rec) = Client(noRetry: true); // exact create-task bodies: no generated task_id
        rec.Status = HttpStatusCode.Created;
        rec.Response = TaskJson;
        var cfg = new QueueConfig { RateLimits = new RateLimits { MaxDispatchesPerHour = 1000 } };
        await c.CreateTaskAsync("q", new TaskCreate { Path = "/p", CreateQueue = cfg });
        Assert.Equal(@"{""path"":""/p"",""create_queue"":{""rate_limits"":{""max_dispatches_per_hour"":1000}}}", rec.Requests[0].Body);
    }

    [Fact]
    public async Task ConflictingTaskFieldsAreRejectedLocally()
    {
        var (c, rec) = Client();
        await Assert.ThrowsAsync<ArgumentException>(() =>
            c.CreateTaskAsync("q", new TaskCreate { Body = new byte[1], JsonBody = new { } }));
        await Assert.ThrowsAsync<ArgumentException>(() =>
            c.CreateTaskAsync("q", new TaskCreate { Delay = TimeSpan.FromSeconds(1), ScheduleTime = DateTimeOffset.UtcNow }));
        var both = await Assert.ThrowsAsync<ArgumentException>(() =>
            c.CreateTaskAsync("q", new TaskCreate { Url = "https://a.example/x", Path = "/x" }));
        Assert.Equal("pushq: set Url or Path, not both", both.Message);
        await Assert.ThrowsAsync<ArgumentException>(() =>
            c.CreateTasksAsync("q", new[] { new TaskCreate { Url = "https://a.example/x", Path = "/x" } }));
        await Assert.ThrowsAsync<ArgumentException>(() =>
            c.CreateTaskAsync("q", new TaskCreate { Path = "/x", ExpiresAt = DateTimeOffset.UtcNow.AddHours(1), ExpireAfter = TimeSpan.FromHours(1) }));
        Assert.Empty(rec.Requests);
    }

    [Fact]
    public async Task PatchRateLimitOverrideSetClearAndUnset()
    {
        var (c, rec) = Client();
        rec.Response = QueueJson;
        await c.PatchQueueAsync("ig/1/dm", new QueuePatch
        {
            RateLimitOverride = new RateLimitOverride { MaxDispatchesPerHour = 250, ExpiresInSeconds = 21600 },
        });
        await c.PatchQueueAsync("ig/1/dm", new QueuePatch
        {
            RateLimitOverride = new RateLimitOverride
            {
                MaxDispatchesPerSecond = 2.5, MaxBurstSize = 3, Source = "api", // Source is never sent
                ExpiresAt = new DateTimeOffset(2026, 12, 17, 11, 0, 0, TimeSpan.FromHours(2)),
            },
        });
        await c.PatchQueueAsync("ig/1/dm", new QueuePatch { ClearRateLimitOverride = true });
        await c.PatchQueueAsync("ig/1/dm", new QueuePatch { RateLimits = new RateLimits { MaxDispatchesPerHour = 800 } });
        await c.PatchQueueAsync("ig/1/dm", new QueuePatch { State = QueueState.Running });

        Assert.All(rec.Requests, r => Assert.Equal("PATCH", r.Method));
        Assert.Equal(@"{""rate_limit_override"":{""max_dispatches_per_hour"":250,""expires_in_seconds"":21600}}", rec.Requests[0].Body);
        Assert.Equal(@"{""rate_limit_override"":{""max_dispatches_per_second"":2.5,""max_burst_size"":3,""expires_at"":""2026-12-17T09:00:00.0000000Z""}}", rec.Requests[1].Body);
        // Clearing must send an explicit null; leaving it unset must omit the key.
        Assert.Equal(@"{""rate_limit_override"":null}", rec.Requests[2].Body);
        Assert.Equal(@"{""rate_limits"":{""max_dispatches_per_hour"":800}}", rec.Requests[3].Body);
        Assert.Equal(@"{""state"":""running""}", rec.Requests[4].Body);

        await Assert.ThrowsAsync<ArgumentException>(() => c.PatchQueueAsync("ig/1/dm", new QueuePatch
        {
            RateLimitOverride = new RateLimitOverride { MaxDispatchesPerHour = 1, ExpiresInSeconds = 60 },
            ClearRateLimitOverride = true,
        }));
        Assert.Equal(5, rec.Requests.Count);
    }

    [Fact]
    public async Task RetryAfterAndRateFactorSettingsAreSentIncludingFalse()
    {
        var (c, rec) = Client(noRetry: true); // exact create-task bodies: no generated task_id
        rec.Response = QueueJson;
        await c.UpsertQueueAsync("q", new QueueConfig { Retry = new RetryConfig { RetryAfterCountsAsAttempt = false } });
        Assert.Equal(@"{""retry"":{""retry_after_counts_as_attempt"":false}}", rec.Requests[0].Body);

        await c.UpsertQueueAsync("q", new QueueConfig
        {
            RateLimits = new RateLimits { MaxDispatchesPerHour = 500, MinDispatchesPerHour = 50, OverrideDurationSeconds = 21600 },
            Retry = new RetryConfig { MaxCooldownSeconds = 3600, RetryAfterCountsAsAttempt = false, MaxRetryAfterRetries = 100 },
        });
        using (var doc = JsonDocument.Parse(rec.Requests[1].Body!))
        {
            var rl = doc.RootElement.GetProperty("rate_limits");
            Assert.Equal(500, rl.GetProperty("max_dispatches_per_hour").GetInt32());
            Assert.Equal(50, rl.GetProperty("min_dispatches_per_hour").GetInt32());
            Assert.Equal(21600, rl.GetProperty("override_duration_seconds").GetDouble());
            Assert.False(rl.TryGetProperty("min_dispatches_per_second", out _));
            var retry = doc.RootElement.GetProperty("retry");
            Assert.Equal(3600, retry.GetProperty("max_cooldown_seconds").GetDouble());
            Assert.Equal(JsonValueKind.False, retry.GetProperty("retry_after_counts_as_attempt").ValueKind);
            Assert.Equal(100, retry.GetProperty("max_retry_after_retries").GetInt32());
            Assert.False(retry.TryGetProperty("max_attempts", out _));
        }

        rec.Status = HttpStatusCode.Created;
        rec.Response = TaskJson;
        await c.CreateTaskAsync("q", new TaskCreate
        {
            Path = "/p", CreateQueue = new QueueConfig { RateLimits = new RateLimits { MinDispatchesPerSecond = 0.5 } },
        });
        Assert.Equal(@"{""path"":""/p"",""create_queue"":{""rate_limits"":{""min_dispatches_per_second"":0.5}}}", rec.Requests[2].Body);
    }

    [Fact]
    public async Task CreateTaskAndBatchSendExpiry()
    {
        var (c, rec) = Client(noRetry: true); // exact create-task bodies: no generated task_id
        rec.Status = HttpStatusCode.Created;
        rec.Response = TaskJson;
        await c.CreateTaskAsync("q", new TaskCreate { Path = "/p", ExpiresAt = new DateTimeOffset(2026, 12, 17, 9, 0, 0, TimeSpan.Zero) });
        await c.CreateTaskAsync("q", new TaskCreate { Path = "/p", ExpireAfter = TimeSpan.FromHours(1) });
        await c.CreateTaskAsync("q", new TaskCreate { Path = "/p" });
        Assert.Equal(@"{""path"":""/p"",""expires_at"":""2026-12-17T09:00:00.0000000Z""}", rec.Requests[0].Body);
        Assert.Equal(@"{""path"":""/p"",""expire_after_seconds"":3600}", rec.Requests[1].Body);
        Assert.Equal(@"{""path"":""/p""}", rec.Requests[2].Body);

        rec.Status = HttpStatusCode.OK;
        rec.Response = @"{""results"":[]}";
        await c.CreateTasksAsync("q", new[]
        {
            new TaskCreate { Path = "/a", ExpireAfter = TimeSpan.FromSeconds(60) },
            new TaskCreate { Path = "/b", ExpiresAt = new DateTimeOffset(2026, 12, 17, 0, 0, 0, TimeSpan.Zero) },
            new TaskCreate { Path = "/c" },
        });
        Assert.Equal(@"{""tasks"":[{""path"":""/a"",""expire_after_seconds"":60},{""path"":""/b"",""expires_at"":""2026-12-17T00:00:00.0000000Z""},{""path"":""/c""}]}", rec.Requests[3].Body);

        var both = new TaskCreate { Path = "/p", ExpiresAt = DateTimeOffset.UtcNow.AddHours(1), ExpireAfter = TimeSpan.FromHours(1) };
        await Assert.ThrowsAsync<ArgumentException>(() => c.CreateTaskAsync("q", both));
        await Assert.ThrowsAsync<ArgumentException>(() => c.CreateTasksAsync("q", new[] { both }));
        Assert.Equal(4, rec.Requests.Count);
    }

    private const string ThrottledQueueJson = @"{""name"":""ig/1/dm"",""state"":""running"",
        ""rate_limits"":{""max_dispatches_per_second"":0.125,""max_dispatches_per_hour"":450,""max_burst_size"":1,""max_concurrent_dispatches"":1,
            ""min_dispatches_per_second"":0.0125,""min_dispatches_per_hour"":45,""override_duration_seconds"":21600},
        ""retry"":{""max_attempts"":5,""max_retry_duration_seconds"":0,""min_backoff_seconds"":0.1,""max_backoff_seconds"":3600,""max_doublings"":16,
            ""max_cooldown_seconds"":3600,""retry_after_counts_as_attempt"":false,""max_retry_after_retries"":100},
        ""target"":{""has_signing_secret"":false},
        ""created_at"":""2026-01-02T03:04:05Z"",""updated_at"":""2026-01-02T03:04:06Z"",
        ""rate_limit_override"":{""max_dispatches_per_second"":0.0625,""max_dispatches_per_hour"":225,""max_burst_size"":1,
            ""expires_at"":""2026-12-16T18:00:00Z"",""source"":""response""},
        ""effective_rate_limits"":{""max_dispatches_per_second"":0.0625,""max_dispatches_per_hour"":225,""max_burst_size"":1,""max_concurrent_dispatches"":1},
        ""cooldown_until"":""2026-12-16T12:30:00Z"",
        ""last_cooldown"":{""status"":429,""task_id"":""dm-1"",""started_at"":""2026-12-16T12:00:00Z"",""until"":""2026-12-16T12:30:00Z""}}";

    [Fact]
    public async Task QueueParsesOverrideCooldownAndNewSettings()
    {
        var (c, rec) = Client();
        rec.Response = ThrottledQueueJson;
        var q = await c.GetQueueAsync("ig/1/dm");

        Assert.Equal(45, q.RateLimits.MinDispatchesPerHour);
        Assert.Equal(0.0125, q.RateLimits.MinDispatchesPerSecond);
        Assert.Equal(21600, q.RateLimits.OverrideDurationSeconds);
        Assert.Equal(3600, q.Retry.MaxCooldownSeconds);
        Assert.False(q.Retry.RetryAfterCountsAsAttempt);
        Assert.Equal(100, q.Retry.MaxRetryAfterRetries);

        var o = q.RateLimitOverride;
        Assert.NotNull(o);
        Assert.Equal(0.0625, o!.MaxDispatchesPerSecond);
        Assert.Equal(225, o.MaxDispatchesPerHour);
        Assert.Equal(1, o.MaxBurstSize);
        Assert.Equal(new DateTimeOffset(2026, 12, 16, 18, 0, 0, TimeSpan.Zero), o.ExpiresAt);
        Assert.Equal("response", o.Source);
        Assert.Null(o.ExpiresInSeconds);

        Assert.NotNull(q.EffectiveRateLimits);
        Assert.Equal(225, q.EffectiveRateLimits!.MaxDispatchesPerHour);
        Assert.Equal(1, q.EffectiveRateLimits.MaxConcurrentDispatches);
        Assert.Equal(new DateTimeOffset(2026, 12, 16, 12, 30, 0, TimeSpan.Zero), q.CooldownUntil);

        var cd = q.LastCooldown;
        Assert.NotNull(cd);
        Assert.Equal(429, cd!.Status);
        Assert.Equal("dm-1", cd.TaskId);
        Assert.Equal(new DateTimeOffset(2026, 12, 16, 12, 0, 0, TimeSpan.Zero), cd.StartedAt);
        Assert.Equal(new DateTimeOffset(2026, 12, 16, 12, 30, 0, TimeSpan.Zero), cd.Until);

        // Older responses (and explicit nulls) leave the new fields null.
        rec.Response = QueueJson;
        var old = await c.GetQueueAsync("q");
        Assert.Null(old.RateLimitOverride);
        Assert.Null(old.EffectiveRateLimits);
        Assert.Null(old.CooldownUntil);
        Assert.Null(old.LastCooldown);
        Assert.Null(old.Retry.RetryAfterCountsAsAttempt);

        rec.Response = @"{""name"":""q"",""state"":""running"",""rate_limits"":{},""retry"":{},""target"":{},
            ""created_at"":""2026-01-02T03:04:05Z"",""updated_at"":""2026-01-02T03:04:06Z"",
            ""rate_limit_override"":null,""cooldown_until"":null}";
        var cleared = await c.GetQueueAsync("q");
        Assert.Null(cleared.RateLimitOverride);
        Assert.Null(cleared.CooldownUntil);
    }

    [Fact]
    public async Task ExpiredTasksAndStatsParse()
    {
        var (c, rec) = Client();
        rec.Response = @"{""id"":""t1"",""queue"":""q"",""state"":""expired"",""url"":""/x"",""method"":""POST"",
            ""schedule_time"":""2026-01-02T03:04:05Z"",""created_at"":""2026-01-02T03:04:05Z"",
            ""dispatch_deadline_seconds"":600,""dispatch_count"":0,""response_count"":0,
            ""expires_at"":""2026-12-16T12:00:00Z"",""retry_after_retries"":4}";
        var t = await c.GetTaskAsync("q", "t1");
        Assert.Equal(TaskState.Expired, t.State);
        Assert.Equal(new DateTimeOffset(2026, 12, 16, 12, 0, 0, TimeSpan.Zero), t.ExpiresAt);
        Assert.Equal(4, t.RetryAfterRetries);

        rec.Response = TaskJson;
        var plain = await c.GetTaskAsync("q", "t1");
        Assert.Null(plain.ExpiresAt);
        Assert.Equal(0, plain.RetryAfterRetries);

        rec.Response = @"{""state"":""running"",""expired"":3,""expired_last_1m"":1,""expired_last_1h"":2}";
        var st = await c.GetQueueStatsAsync("q");
        Assert.Equal(3, st.Expired);
        Assert.Equal(1, st.ExpiredLast1m);
        Assert.Equal(2, st.ExpiredLast1h);

        rec.Response = @"{""tasks"":[],""next_page_token"":""""}";
        await c.ListTasksAsync("q", new ListTasksOptions { State = TaskState.Expired });
        Assert.Equal("http://pushq.test/v1/queues/q/tasks?state=expired", rec.Requests[3].Url);
    }

    [Fact]
    public async Task ListTasksBuildsQueryAndPages()
    {
        var (c, rec) = Client();
        rec.Response = @"{""tasks"":[],""next_page_token"":""abc""}";
        var page = await c.ListTasksAsync("user/ig", new ListTasksOptions { State = TaskState.Failed, View = TaskView.Full, PageSize = 25, PageToken = "x/y" });

        Assert.Equal("http://pushq.test/v1/queues/user%2Fig/tasks?state=failed&view=full&page_size=25&page_token=x%2Fy", rec.Requests[0].Url);
        Assert.Equal("abc", page.NextPageToken);
        Assert.Empty(page.Items);

        rec.Response = @"{""tasks"":[],""next_page_token"":""""}";
        Assert.Null((await c.ListTasksAsync("q")).NextPageToken);
    }

    [Fact]
    public async Task ProblemJsonBecomesPushqException()
    {
        var (c, rec) = Client();
        rec.Status = HttpStatusCode.Conflict;
        rec.Response = @"{""type"":""about:blank"",""title"":""Conflict"",""status"":409,""code"":""already_exists"",""detail"":""task t1 exists""}";
        var ex = await Assert.ThrowsAsync<PushqException>(() => c.CreateTaskAsync("q", new TaskCreate { Path = "/x" }));
        Assert.Equal(409, ex.Status);
        Assert.Equal("already_exists", ex.Code);
        Assert.Equal("task t1 exists", ex.Detail);
        Assert.True(ex.IsCode("already_exists"));
        Assert.False(ex.IsCode("not_found"));
        Assert.Single(rec.Requests); // a 409 on the first attempt is not retried

        rec.Status = HttpStatusCode.BadGateway;
        rec.Response = "<html>bad gateway</html>";
        var ex2 = await Assert.ThrowsAsync<PushqException>(() => c.GetQueueAsync("q"));
        Assert.Equal(502, ex2.Status);
        Assert.Equal("internal", ex2.Code);
    }

    [Fact]
    public async Task ListQueuesFiltersByStateWithTaskCounts()
    {
        var (c, rec) = Client();
        rec.Response = @"{""queues"":[" + QueueJson.Replace(@"""state"":""paused"",", @"""state"":""paused"",""task_count"":12,") + "," + QueueJson + @"]}";
        var page = await c.ListQueuesAsync(new ListQueuesOptions { NamePrefix = "user/", State = QueueState.Paused, TaskCounts = true, PageSize = 5 });
        Assert.Equal("http://pushq.test/v1/queues?name_prefix=user%2F&state=paused&task_counts=true&page_size=5", rec.Requests[0].Url);
        Assert.Equal(12, page.Items[0].TaskCount);
        Assert.Null(page.Items[1].TaskCount);

        await c.ListQueuesAsync(new ListQueuesOptions { State = QueueState.Disabled });
        await c.ListQueuesAsync();
        Assert.Equal("http://pushq.test/v1/queues?state=disabled", rec.Requests[1].Url);
        Assert.Equal("http://pushq.test/v1/queues", rec.Requests[2].Url);
    }

    [Fact]
    public async Task CountQueues()
    {
        var (c, rec) = Client();
        rec.Response = @"{""total"":6,""running"":3,""paused"":2,""disabled"":1}";
        var n = await c.CountQueuesAsync("user/");
        Assert.Equal("GET", rec.Requests[0].Method);
        Assert.Equal("http://pushq.test/v1/queues:count?name_prefix=user%2F", rec.Requests[0].Url);
        Assert.Equal(6, n.Total);
        Assert.Equal(3, n.Running);
        Assert.Equal(2, n.Paused);
        Assert.Equal(1, n.Disabled);
        await c.CountQueuesAsync();
        Assert.Equal("http://pushq.test/v1/queues:count", rec.Requests[1].Url);
    }

    [Fact]
    public async Task DeleteHandlesNoContent()
    {
        var (c, rec) = Client();
        rec.Status = HttpStatusCode.NoContent;
        rec.Response = "";
        await c.DeleteTaskAsync("q", "t1");
        Assert.Equal("DELETE", rec.Requests[0].Method);
        Assert.Equal("http://pushq.test/v1/queues/q/tasks/t1", rec.Requests[0].Url);
    }
}

using System;
using System.Collections.Generic;
using System.Linq;
using System.Net.Http;
using System.Runtime.ExceptionServices;
using System.Security.Cryptography;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace Pushq
{
    // What happened during one call's attempts (for fallback records).
    internal sealed class CallTrace
    {
        public int Attempts;
        public DateTimeOffset FirstAttemptAt = DateTimeOffset.UtcNow;
        // Some attempt failed in a way that could have reached pushq (not
        // refused, not a DNS failure, not a 429).
        public bool MayHaveApplied;
    }

    public sealed partial class PushqClient
    {
        private const int MaxRecordsPerPass = 500;
        private static readonly TimeSpan ClaimLease = TimeSpan.FromSeconds(60);
        private static readonly TimeSpan FirstRetryAfterDeferral = TimeSpan.FromSeconds(1);

        private readonly FallbackOptions? _fallback;
        private readonly IFallbackStore? _store;
        private readonly string _owner = NewOwnerId();
        private readonly SemaphoreSlim _passLock = new SemaphoreSlim(1, 1);

        // Background flusher state.
        private readonly CancellationTokenSource _stop = new CancellationTokenSource();
        private readonly SemaphoreSlim _kick = new SemaphoreSlim(0, 1);
        private readonly object _sched = new object();
        private static readonly AsyncLocal<bool> InFlusher = new AsyncLocal<bool>();
        private Task? _loop;
        private DateTimeOffset _dueAt = DateTimeOffset.MinValue; // startup pass
        private TimeSpan _backoff = TimeSpan.Zero;               // > 0 while passes stop on pushq failures
        private long _deferrals;

        // --- enqueue ---

        /// <summary>
        /// Creates a task like <see cref="CreateTaskAsync"/>, but when pushq is unreachable or failing
        /// (connection errors, timeouts, 429, 500, 502, 503, 504 after the client's retries) and a
        /// <see cref="PushqClientOptions.Fallback"/> store is configured, saves the task there and
        /// returns <see cref="EnqueueStatus.Deferred"/>; it is sent later. Other errors throw as usual.
        /// A missing <see cref="TaskCreate.TaskId"/> always gets a UUIDv7 (even with retries off) so a
        /// later replay can't create a duplicate. If the store can't save the task, the original pushq
        /// error is thrown (the store error is in its <c>Data["pushq.fallback_store_error"]</c>).
        /// Without a fallback store this is <see cref="CreateTaskAsync"/> returning a Created result.
        /// </summary>
        public async Task<EnqueueResult> EnqueueAsync(string queue, TaskCreate task, CancellationToken ct = default)
        {
            QueuePath(queue);
            var wire = Wire.TaskCreate(task, _bodyOptions, Uuid7.NewString());
            var taskId = (string)wire["task_id"]!;
            var trace = new CallTrace();
            Exception failure;
            try
            {
                var created = await CreateTaskWireAsync(queue, wire, trace, ct).ConfigureAwait(false);
                return new EnqueueResult(EnqueueStatus.Created, created.Id.Length > 0 ? created.Id : taskId, created, null);
            }
            catch (Exception e) when (_store != null && IsDeferrable(e, ct))
            {
                failure = e;
            }

            var rec = FallbackRecord.Create(_base, queue, taskId, wire, null, trace.FirstAttemptAt, DateTimeOffset.UtcNow,
                trace.MayHaveApplied, trace.Attempts, ShortError(failure));
            var key = rec.Key;
            try
            {
                await _store!.PutAsync(key, rec.Serialize(), ct).ConfigureAwait(false);
            }
            catch (Exception storeError) when (!(storeError is OperationCanceledException && ct.IsCancellationRequested))
            {
                failure.Data["pushq.fallback_store_error"] = storeError;
                ReportError(storeError);
                ExceptionDispatchInfo.Capture(failure).Throw();
            }
            Deferred(rec.Info(key), failure);
            return new EnqueueResult(EnqueueStatus.Deferred, taskId, null, failure);
        }

        /// <summary>Like <see cref="EnqueueTasksAsync(string, IEnumerable{TaskCreate}, QueueConfig?, CancellationToken)"/> without creating the queue.</summary>
        public Task<IReadOnlyList<EnqueueItemResult>> EnqueueTasksAsync(string queue, IEnumerable<TaskCreate> tasks, CancellationToken ct = default)
            => EnqueueTasksAsync(queue, tasks, null, ct);

        /// <summary>
        /// Creates up to 500 tasks like <see cref="CreateTasksAsync(string, IEnumerable{TaskCreate}, QueueConfig?, CancellationToken)"/>,
        /// with the fallback store of <see cref="EnqueueAsync"/>: if the whole request fails because pushq is
        /// unreachable or failing, every task is saved (each with <paramref name="createQueue"/>, if set) and
        /// reported <see cref="EnqueueStatus.Deferred"/>; items pushq answered with an <c>internal</c> error are
        /// saved too; other per-item errors are <see cref="EnqueueStatus.Failed"/>. Every task gets an ID.
        /// </summary>
        public async Task<IReadOnlyList<EnqueueItemResult>> EnqueueTasksAsync(string queue, IEnumerable<TaskCreate> tasks, QueueConfig? createQueue, CancellationToken ct = default)
        {
            var items = BatchItems(queue, tasks, Uuid7.NewString, "EnqueueTasksAsync");
            var cq = createQueue == null ? null : Wire.QueueConfig(createQueue, null);
            var ids = items.Select(i => (string)i["task_id"]!).ToList();
            var trace = new CallTrace();
            IReadOnlyList<BatchResult>? results = null;
            Exception? failure = null;
            try
            {
                results = await CreateTasksWireAsync(queue, items, cq, trace, ct).ConfigureAwait(false);
            }
            catch (Exception e) when (_store != null && IsDeferrable(e, ct))
            {
                failure = e;
            }
            return failure != null
                ? await DeferBatchAsync(queue, items, cq, ids, trace, failure, ct).ConfigureAwait(false)
                : await BatchOutcomesAsync(queue, items, cq, ids, trace, results!, ct).ConfigureAwait(false);
        }

        // The whole batch request failed: save every item, or none.
        private async Task<IReadOnlyList<EnqueueItemResult>> DeferBatchAsync(string queue, List<Dictionary<string, object?>> items,
            Dictionary<string, object?>? cq, List<string> ids, CallTrace trace, Exception failure, CancellationToken ct)
        {
            var now = DateTimeOffset.UtcNow;
            var records = items.Select((w, i) => FallbackRecord.Create(_base, queue, ids[i], w, cq, trace.FirstAttemptAt, now,
                trace.MayHaveApplied, trace.Attempts, ShortError(failure))).ToList();
            var saved = new List<string>();
            try
            {
                foreach (var rec in records)
                {
                    var key = rec.Key;
                    await _store!.PutAsync(key, rec.Serialize(), ct).ConfigureAwait(false);
                    saved.Add(key);
                }
            }
            catch (Exception storeError) when (!(storeError is OperationCanceledException && ct.IsCancellationRequested))
            {
                // All or nothing: the caller gets the error and may retry the whole batch.
                foreach (var key in saved)
                {
                    try
                    {
                        await _store!.DeleteAsync(key, CancellationToken.None).ConfigureAwait(false);
                    }
                    catch (Exception)
                    {
                        // best effort; a leftover record is deduplicated by its task ID
                    }
                }
                failure.Data["pushq.fallback_store_error"] = storeError;
                ReportError(storeError);
                ExceptionDispatchInfo.Capture(failure).Throw();
            }
            var deferred = new List<EnqueueItemResult>();
            for (var i = 0; i < records.Count; i++)
            {
                Deferred(records[i].Info(records[i].Key), failure);
                deferred.Add(new EnqueueItemResult(i, EnqueueStatus.Deferred, ids[i], null, null, failure));
            }
            return deferred;
        }

        private async Task<IReadOnlyList<EnqueueItemResult>> BatchOutcomesAsync(string queue, List<Dictionary<string, object?>> items,
            Dictionary<string, object?>? cq, List<string> ids, CallTrace trace, IReadOnlyList<BatchResult> results, CancellationToken ct)
        {
            var output = new List<EnqueueItemResult>(results.Count);
            foreach (var r in results)
            {
                var id = r.Task?.Id is { Length: > 0 } tid ? tid : r.Index >= 0 && r.Index < ids.Count ? ids[r.Index] : "";
                if (r.Task != null)
                {
                    output.Add(new EnqueueItemResult(r.Index, EnqueueStatus.Created, id, r.Task, null, null));
                    continue;
                }
                if (_store != null && r.Error?.Code == "internal" && r.Index >= 0 && r.Index < items.Count)
                {
                    var cause = new PushqException(500, "internal", r.Error.Detail);
                    var rec = FallbackRecord.Create(_base, queue, id, items[r.Index], cq, trace.FirstAttemptAt, DateTimeOffset.UtcNow,
                        true, trace.Attempts, "500 internal (batch item)");
                    try
                    {
                        await _store!.PutAsync(rec.Key, rec.Serialize(), ct).ConfigureAwait(false);
                        Deferred(rec.Info(rec.Key), cause);
                        output.Add(new EnqueueItemResult(r.Index, EnqueueStatus.Deferred, id, null, r.Error, cause));
                        continue;
                    }
                    catch (Exception storeError) when (!(storeError is OperationCanceledException && ct.IsCancellationRequested))
                    {
                        ReportError(storeError);
                    }
                }
                output.Add(new EnqueueItemResult(r.Index, EnqueueStatus.Failed, id, null, r.Error, null));
            }
            return output;
        }

        /// <summary>Number of records in the fallback store (0 without one).</summary>
        public async Task<int> PendingCountAsync(CancellationToken ct = default)
            => _store == null ? 0 : (await _store.ListAsync(ct).ConfigureAwait(false)).Count;

        // Final errors worth saving the task for: transport failures (including
        // per-attempt timeouts) and 429/500/502/503/504. Never caller cancellation.
        private static bool IsDeferrable(Exception e, CancellationToken ct)
            => e is PushqException pe ? IsDeferrableStatus(pe.Status) : RetryPolicy.IsTransport(e, ct);

        private static bool IsDeferrableStatus(int status)
            => status == 429 || status == 500 || status == 502 || status == 503 || status == 504;

        // Short and free of request bodies.
        private static string ShortError(Exception e)
        {
            if (e is PushqException pe) return pe.Status + " " + pe.Code;
            var msg = e.GetType().Name + ": " + e.Message;
            return msg.Length > 200 ? msg.Substring(0, 200) : msg;
        }

        // --- flush ---

        /// <summary>
        /// Sends what the fallback store holds, once (up to 500 records): delivered records are removed,
        /// expired or too old ones dropped, and the pass stops at the first failure caused by pushq.
        /// Safe to call while the background flusher runs (passes in one client never overlap, and
        /// claims keep clients sharing a store from sending a record twice). Call it before a
        /// short-lived process exits. Without a fallback store it returns an empty report.
        /// </summary>
        public async Task<FlushReport> FlushAsync(CancellationToken ct = default)
            => (await RunPassAsync(ct, CancellationToken.None).ConfigureAwait(false)).Report;

        private enum Outcome
        {
            Skipped,
            Delivered,
            Dropped,
            Stop,           // keep the rest for later (401/403)
            StopDeferrable, // pushq is down: stop and back off
        }

        private sealed class PassResult
        {
            public PassResult(FlushReport report, bool stoppedOnDeferrable)
            {
                Report = report;
                StoppedOnDeferrable = stoppedOnDeferrable;
            }

            public FlushReport Report { get; }
            public bool StoppedOnDeferrable { get; }
        }

        private async Task<PassResult> RunPassAsync(CancellationToken ct, CancellationToken stopping)
        {
            var errors = new List<Exception>();
            if (_store == null) return new PassResult(new FlushReport(0, 0, 0, errors), false);
            await _passLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                IReadOnlyList<string> keys;
                try
                {
                    keys = await _store.ListAsync(ct).ConfigureAwait(false);
                }
                catch (Exception e) when (!CallerCancelled(e, ct))
                {
                    Error(errors, e);
                    return new PassResult(new FlushReport(0, 0, 0, errors), false);
                }
                int delivered = 0, dropped = 0, processed = 0;
                var stoppedOnDeferrable = false;
                foreach (var key in keys)
                {
                    if (processed >= MaxRecordsPerPass || stopping.IsCancellationRequested) break;
                    processed++;
                    var outcome = await ProcessRecordAsync(key, errors, ct).ConfigureAwait(false);
                    if (outcome == Outcome.Delivered) delivered++;
                    else if (outcome == Outcome.Dropped) dropped++;
                    else if (outcome == Outcome.Stop) break;
                    else if (outcome == Outcome.StopDeferrable)
                    {
                        stoppedOnDeferrable = true;
                        break;
                    }
                }
                return new PassResult(new FlushReport(delivered, dropped, keys.Count - delivered - dropped, errors), stoppedOnDeferrable);
            }
            finally
            {
                _passLock.Release();
            }
        }

        private async Task<Outcome> ProcessRecordAsync(string key, List<Exception> errors, CancellationToken ct)
        {
            var store = _store!;
            var fb = _fallback!;
            try
            {
                if (!await store.TryClaimAsync(key, _owner, ClaimLease, ct).ConfigureAwait(false)) return Outcome.Skipped;
            }
            catch (Exception e) when (!CallerCancelled(e, ct))
            {
                Error(errors, e);
                return Outcome.Skipped;
            }

            var deleted = false;
            try
            {
                var data = await store.GetAsync(key, ct).ConfigureAwait(false);
                if (data == null) return Outcome.Skipped;
                FallbackRecord rec;
                try
                {
                    rec = FallbackRecord.Parse(data, key);
                }
                catch (FallbackRecordException e)
                {
                    Error(errors, e);
                    return Outcome.Skipped;
                }
                if (!string.Equals(rec.BaseUrl, _base, StringComparison.Ordinal)) return Outcome.Skipped; // another server's record

                var info = rec.Info(key);
                var now = DateTimeOffset.UtcNow;
                if (rec.ExpiresAt is DateTimeOffset exp && exp <= now)
                {
                    await store.DeleteAsync(key, ct).ConfigureAwait(false);
                    deleted = true;
                    Dropped(info, "expired", null);
                    return Outcome.Dropped;
                }
                if (now - rec.SavedAt > fb.MaxAge)
                {
                    await store.DeleteAsync(key, ct).ConfigureAwait(false);
                    deleted = true;
                    Dropped(info, "max_age", null);
                    return Outcome.Dropped;
                }

                var taskPath = TaskPath(rec.Queue, rec.TaskId);
                Exception? failure = null;
                var reached = false;
                // Dedup guard: pushq forgets task IDs after a while, so a record that may
                // already have been created is looked up before it is sent again.
                if (rec.MayHaveApplied && now - rec.SavedAt > fb.DedupCheckAfter)
                {
                    try
                    {
                        var got = await ExecuteAsync(HttpMethod.Get, taskPath, null, RetryClass.Safe, ct, null, singleAttempt: true).ConfigureAwait(false);
                        if (got.IsSuccess)
                        {
                            var existing = Parse<PushqTask>(got);
                            await store.DeleteAsync(key, ct).ConfigureAwait(false);
                            deleted = true;
                            Delivered(info, existing, true);
                            return Outcome.Delivered;
                        }
                        if (got.Status != 404)
                        {
                            failure = ToException(got.Status, got.Text);
                            reached = got.Status != 429;
                        }
                    }
                    catch (Exception e) when (RetryPolicy.IsTransport(e, ct))
                    {
                        failure = e;
                        reached = !RetryPolicy.DefinitelyNotSent(e);
                    }
                    catch (JsonException e)
                    {
                        failure = e; // unparseable response
                    }
                }

                if (failure == null)
                {
                    try
                    {
                        var reply = await ExecuteAsync(HttpMethod.Post, QueuePath(rec.Queue) + "/tasks", rec.RequestJson, RetryClass.Safe, ct, null, singleAttempt: true).ConfigureAwait(false);
                        if (reply.IsSuccess)
                        {
                            var created = Parse<PushqTask>(reply);
                            await store.DeleteAsync(key, ct).ConfigureAwait(false);
                            deleted = true;
                            Delivered(info, created, false);
                            return Outcome.Delivered;
                        }
                        var err = ToException(reply.Status, reply.Text);
                        if (reply.Status == 409 && err.IsCode("already_exists"))
                        {
                            var existing = await TryGetOnceAsync(taskPath, ct).ConfigureAwait(false);
                            await store.DeleteAsync(key, ct).ConfigureAwait(false);
                            deleted = true;
                            Delivered(info, existing, true);
                            return Outcome.Delivered;
                        }
                        failure = err;
                        reached = reply.Status != 429;
                    }
                    catch (Exception e) when (RetryPolicy.IsTransport(e, ct))
                    {
                        failure = e;
                        reached = !RetryPolicy.DefinitelyNotSent(e);
                    }
                    catch (JsonException e)
                    {
                        failure = e; // unparseable response
                    }
                }

                var f = failure!;
                var status = (f as PushqException)?.Status ?? 0;
                if (status == 401 || status == 403)
                {
                    Error(errors, f); // a config problem: keep the record
                    return Outcome.Stop;
                }
                if (status >= 400 && status < 500 && status != 429)
                {
                    await store.DeleteAsync(key, ct).ConfigureAwait(false);
                    deleted = true;
                    Dropped(info, "rejected: " + ((PushqException)f).Code, f);
                    return Outcome.Dropped;
                }
                if (!(f is PushqException) ? !RetryPolicy.IsTransport(f, ct) : !IsDeferrableStatus(status))
                {
                    // Unknown failure (e.g. 501, an unparseable response): keep the record, never drop it.
                    Error(errors, f);
                    return Outcome.Stop;
                }
                // pushq is unreachable or failing: keep the record and stop the pass.
                rec.Attempts++;
                rec.LastError = ShortError(f);
                rec.MayHaveApplied |= reached;
                await store.PutAsync(key, rec.Serialize(), ct).ConfigureAwait(false);
                return Outcome.StopDeferrable;
            }
            catch (Exception e) when (!CallerCancelled(e, ct))
            {
                Error(errors, e);
                return Outcome.Skipped;
            }
            finally
            {
                if (!deleted)
                {
                    try
                    {
                        await store.ReleaseAsync(key, _owner, CancellationToken.None).ConfigureAwait(false);
                    }
                    catch (Exception)
                    {
                        // best effort; the lease expires
                    }
                }
            }
        }

        private async Task<PushqTask?> TryGetOnceAsync(string path, CancellationToken ct)
        {
            try
            {
                var r = await ExecuteAsync(HttpMethod.Get, path, null, RetryClass.Safe, ct, null, singleAttempt: true).ConfigureAwait(false);
                return r.IsSuccess ? Parse<PushqTask>(r) : null;
            }
            catch (Exception e) when (!CallerCancelled(e, ct))
            {
                return null;
            }
        }

        private static bool CallerCancelled(Exception e, CancellationToken ct)
            => e is OperationCanceledException && ct.IsCancellationRequested;

        private static string NewOwnerId()
        {
            var b = new byte[8];
            using (var rng = RandomNumberGenerator.Create()) rng.GetBytes(b);
            return BitConverter.ToString(b).Replace("-", "").ToLowerInvariant();
        }

        // --- callbacks (exceptions they throw are ignored) ---

        private void Deferred(FallbackRecordInfo info, Exception error)
        {
            Invoke(() => _fallback!.OnDeferred?.Invoke(info, error));
            Interlocked.Increment(ref _deferrals);
            ScheduleSoon();
        }

        private void Delivered(FallbackRecordInfo info, PushqTask? task, bool alreadyExisted)
            => Invoke(() => _fallback!.OnDelivered?.Invoke(info, task, alreadyExisted));

        private void Dropped(FallbackRecordInfo info, string reason, Exception? error)
            => Invoke(() => _fallback!.OnDropped?.Invoke(info, reason, error));

        private void Error(List<Exception> errors, Exception e)
        {
            errors.Add(e);
            ReportError(e);
        }

        private void ReportError(Exception e) => Invoke(() => _fallback?.OnError?.Invoke(e));

        private static void Invoke(Action a)
        {
            try
            {
                a();
            }
            catch (Exception)
            {
                // callback errors are ignored
            }
        }

        // --- background flusher ---

        private void StartFlusher() => _loop = Task.Run(FlusherLoopAsync);

        private async Task FlusherLoopAsync()
        {
            InFlusher.Value = true;
            var stop = _stop.Token;
            var fb = _fallback!;
            while (!stop.IsCancellationRequested)
            {
                TimeSpan wait;
                lock (_sched) wait = _dueAt == DateTimeOffset.MaxValue ? Timeout.InfiniteTimeSpan : _dueAt - DateTimeOffset.UtcNow;
                if (wait == Timeout.InfiniteTimeSpan || wait > TimeSpan.Zero)
                {
                    try
                    {
                        if (wait != Timeout.InfiniteTimeSpan && wait.TotalMilliseconds > int.MaxValue) wait = TimeSpan.FromMilliseconds(int.MaxValue);
                        await _kick.WaitAsync(wait, stop).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        return;
                    }
                    continue;
                }

                var deferralsBefore = Interlocked.Read(ref _deferrals);
                PassResult? result = null;
                try
                {
                    result = await RunPassAsync(CancellationToken.None, stop).ConfigureAwait(false);
                }
                catch (Exception e)
                {
                    ReportError(e);
                }
                lock (_sched)
                {
                    var now = DateTimeOffset.UtcNow;
                    if (result != null && result.StoppedOnDeferrable && result.Report.Remaining > 0)
                    {
                        // pushq is still down: 1s, 2s, 4s, … capped at the poll interval.
                        var cap = fb.PollInterval > TimeSpan.Zero ? fb.PollInterval : TimeSpan.FromSeconds(60);
                        _backoff = _backoff == TimeSpan.Zero ? FirstRetryAfterDeferral : TimeSpan.FromTicks(Math.Min(_backoff.Ticks * 2, cap.Ticks));
                        if (_backoff > cap) _backoff = cap;
                        _dueAt = now + _backoff;
                    }
                    else
                    {
                        _backoff = TimeSpan.Zero;
                        _dueAt = Interlocked.Read(ref _deferrals) != deferralsBefore
                            ? now + FirstRetryAfterDeferral // a deferral during the pass
                            : fb.PollInterval > TimeSpan.Zero ? now + fb.PollInterval : DateTimeOffset.MaxValue;
                    }
                }
            }
        }

        // After a deferral: a pass in about a second, unless already backing off.
        private void ScheduleSoon()
        {
            if (_loop == null) return;
            lock (_sched)
            {
                if (_backoff != TimeSpan.Zero) return;
                var due = DateTimeOffset.UtcNow + FirstRetryAfterDeferral;
                if (due < _dueAt) _dueAt = due;
            }
            Kick();
        }

        private void Kick()
        {
            try
            {
                if (_kick.CurrentCount == 0) _kick.Release();
            }
            catch (SemaphoreFullException)
            {
            }
            catch (ObjectDisposedException)
            {
            }
        }

        private void StopFlusher()
        {
            if (_loop == null) return;
            _stop.Cancel();
            if (InFlusher.Value) return; // disposed from a callback: don't wait for ourselves
            try
            {
                _loop.GetAwaiter().GetResult();
            }
            catch (Exception)
            {
                // reported already
            }
        }

        /// <summary>
        /// Stops the background fallback flusher: no new pass or record is started, and this waits
        /// for a record in progress to finish. The client stays usable; <see cref="FlushAsync"/> still
        /// works afterwards (e.g. a final flush before exit). <see cref="Dispose"/> and
        /// <see cref="DisposeAsync"/> call this too.
        /// </summary>
        public async Task StopFlusherAsync()
        {
            if (_loop == null) return;
            _stop.Cancel();
            if (InFlusher.Value) return;
            try
            {
                await _loop.ConfigureAwait(false);
            }
            catch (Exception)
            {
                // reported already
            }
        }
    }
}

package dispatch

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/blissfulrays/pushq/internal/auth"
	"github.com/blissfulrays/pushq/internal/httpheader"
	"github.com/blissfulrays/pushq/internal/store"
	"github.com/blissfulrays/pushq/internal/version"
)

const (
	errSnippetCap  = 4096
	drainCap       = 256 << 10
	finishTimeout  = 15 * time.Second
	maxRetryAfterH = 24 * time.Hour
)

// RateFactorHeader is the response header (on a 429/503) that asks pushq to
// slow the queue down: the rate in force is multiplied by it (0 < f < 1).
const RateFactorHeader = "Pushq-Rate-Factor"

// Dead-letter reasons (X-Pushq-Deadletter-Reason). An ordinary failure
// carries no reason header, as before.
const (
	deadLetterExpired         = store.EndReasonExpired
	deadLetterRetryAfterLimit = "retry_after_limit"
)

// response is what a failed attempt's HTTP response tells the dispatcher.
type response struct {
	status     int
	retryAfter *time.Duration // parsed Retry-After on a 429/503
	factor     float64        // Pushq-Rate-Factor on a 429/503; 0 = none
}

func (r response) throttled() bool {
	return r.status == http.StatusTooManyRequests || r.status == http.StatusServiceUnavailable
}

// worker performs one dispatch attempt end to end. Runs on its own goroutine;
// must not touch loop-owned state.
func (d *Dispatcher) worker(t store.Task, q store.Queue) {
	defer d.workerWG.Done()

	att, resp, success := d.attempt(t, q)
	now := d.clock.Now()

	var snap *store.Queue
	if success {
		ctx, cancel := context.WithTimeout(context.Background(), finishTimeout)
		ok, err := d.st.FinishAttempt(ctx, now, t.PK, t.LeaseToken, att, store.OutcomeSucceeded, time.Time{})
		cancel()
		if err != nil {
			d.log.Error("finish attempt", "queue", t.Queue, "task", t.ID, "err", err)
		} else if !ok {
			d.log.Debug("lease lost; result discarded", "queue", t.Queue, "task", t.ID)
		}
	} else {
		// A task whose own headers can never be sent won't get better with
		// retries; fail it now (queue-level config can still be fixed, so
		// those errors keep retrying).
		permanent := att.ErrorKind == store.ErrKindConfig && httpheader.Check(t.Headers) != nil
		snap = d.finishFailure(t, q, att, resp, now, permanent)
	}

	// Must not be dropped: inflight accounting is loop-owned and only this
	// message releases the slot.
	d.doneCh <- doneMsg{queueID: t.QueueID, queue: snap}
}

// attempt executes the HTTP request and returns the recorded attempt.
func (d *Dispatcher) attempt(t store.Task, q store.Queue) (att store.Attempt, resp response, success bool) {
	start := d.clock.Now()
	att = store.Attempt{
		TaskPK: t.PK, QueueID: t.QueueID, Number: t.DispatchCount, DispatchTime: start,
	}

	req, err := d.buildRequest(t, q, start)
	if err != nil {
		att.ErrorKind = store.ErrKindConfig
		att.ErrorSnippet = err.Error()
		att.Duration = d.clock.Since(start)
		d.met.DispatchTotal.WithLabelValues("error").Inc()
		d.met.DispatchErrors.WithLabelValues(att.ErrorKind).Inc()
		return att, response{}, false
	}

	ctx, cancel := context.WithTimeout(d.workerCtx, t.DispatchDeadline)
	defer cancel()
	httpResp, err := d.client.Do(req.WithContext(ctx))
	elapsed := d.clock.Since(start)
	att.Duration = elapsed

	if err != nil {
		att.ErrorKind = classifyErr(err)
		att.ErrorSnippet = err.Error()
		d.met.DispatchTotal.WithLabelValues("error").Inc()
		d.met.DispatchErrors.WithLabelValues(att.ErrorKind).Inc()
		d.met.DispatchDuration.Observe(elapsed.Seconds())
		return att, response{}, false
	}
	defer func() {
		io.Copy(io.Discard, io.LimitReader(httpResp.Body, drainCap))
		httpResp.Body.Close()
	}()

	respTime := d.clock.Now()
	att.ResponseTime = &respTime
	att.ResponseStatus = httpResp.StatusCode
	resp.status = httpResp.StatusCode
	success = resp.status >= 200 && resp.status < 300
	d.met.DispatchDuration.Observe(elapsed.Seconds())
	d.met.DispatchTotal.WithLabelValues(codeClass(resp.status)).Inc()

	if !success {
		att.ErrorKind = store.ErrKindNon2xx
		snippet, _ := io.ReadAll(io.LimitReader(httpResp.Body, errSnippetCap))
		att.ErrorSnippet = string(snippet)
		d.met.DispatchErrors.WithLabelValues(att.ErrorKind).Inc()
		if resp.throttled() {
			resp.retryAfter = parseRetryAfter(httpResp.Header.Get("Retry-After"), d.clock.Now())
			resp.factor = parseRateFactor(httpResp.Header.Get(RateFactorHeader))
		}
	}
	return att, resp, success
}

func (d *Dispatcher) buildRequest(t store.Task, q store.Queue, now time.Time) (*http.Request, error) {
	urlStr, err := resolveURL(t, q)
	if err != nil {
		return nil, err
	}
	method := t.Method
	if q.Target.Method != "" {
		method = q.Target.Method
	}
	body := t.Body
	if method == "GET" || method == "HEAD" || method == "DELETE" || method == "OPTIONS" {
		body = nil // method override may strip the body (GCP parity)
	}

	// Tasks stored before header validation existed may still carry headers
	// net/http refuses to send; report that as a config error, not a
	// connection failure.
	if err := httpheader.Check(t.Headers); err != nil {
		return nil, err
	}
	if err := httpheader.Check(q.Target.HeaderOverrides); err != nil {
		return nil, fmt.Errorf("queue header override: %w", err)
	}

	req, err := http.NewRequest(method, urlStr, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}

	for k, v := range t.Headers {
		req.Header.Set(k, v)
	}
	for k, v := range q.Target.HeaderOverrides {
		req.Header.Set(k, v) // queue-level overrides win
	}
	if len(body) > 0 && req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/octet-stream")
	}

	// System headers always win.
	req.Header.Set("User-Agent", "pushq/"+version.Version)
	// Receivers see the queue name their team uses, never the namespace.
	req.Header.Set("X-Pushq-Queue", store.DisplayQueueName(t.Queue))
	req.Header.Set("X-Pushq-Task-Id", t.ID)
	req.Header.Set("X-Pushq-Attempt", strconv.Itoa(t.DispatchCount))
	req.Header.Set("X-Pushq-Execution-Count", strconv.Itoa(t.ResponseCount))
	req.Header.Set("X-Pushq-Scheduled-Time", t.ScheduleTime.UTC().Format(time.RFC3339Nano))

	if q.Target.SigningSecret != "" {
		// webhook-id stays stable across retries so receivers can dedup.
		signed, err := auth.SignedHeaders(q.Target.SigningSecret, store.DisplayQueueName(t.Queue)+"/"+t.ID, now, body)
		if err != nil {
			return nil, fmt.Errorf("sign request: %w", err)
		}
		for k, v := range signed {
			req.Header.Set(k, v)
		}
	}
	return req, nil
}

func resolveURL(t store.Task, q store.Queue) (string, error) {
	if strings.HasPrefix(t.URL, "/") {
		if q.Target.BaseURL == "" {
			return "", fmt.Errorf("task uses a relative path but queue has no target.base_url")
		}
		return strings.TrimSuffix(q.Target.BaseURL, "/") + t.URL, nil
	}
	return t.URL, nil
}

// finishFailure applies retry semantics after a failed attempt. Shared by
// workers and the lease sweeper. When a 429/503 changed the queue's throttle
// state (cooldown, rate override) it returns the stored queue, for the
// scheduler to adopt.
//
// A 429/503 with Retry-After stops the queue for
// cooldown = min(Retry-After, retry.max_cooldown) and retries the task when
// the cooldown ends: its delay is max(cooldown, min(Retry-After,
// max_backoff)), which with the default 30 s cap is exactly the old rule.
// With retry.retry_after_counts_as_attempt=false the response gives its
// attempt back (up to max_retry_after_retries times).
func (d *Dispatcher) finishFailure(t store.Task, q store.Queue, att store.Attempt, resp response, now time.Time, permanent bool) *store.Queue {
	rc := t.RetryOverride.Merge(q.Retry)
	attempts := t.DispatchCount
	withRetryAfter := resp.throttled() && resp.retryAfter != nil
	uncounted := withRetryAfter && rc.RetryAfterUncounted
	counted := attempts // attempts that count toward max_attempts
	if uncounted {
		counted--
	}

	ctx, cancel := context.WithTimeout(context.Background(), finishTimeout)
	defer cancel()

	// Out of retries (or a permanent error): fail. As before, such a
	// response does not cool the queue down.
	if permanent || Exhausted(rc, counted, t.FirstAttemptAt, now) {
		d.fail(ctx, t, q, att, now, "")
		return nil
	}

	var snap *store.Queue
	cooldown := time.Duration(0)
	if withRetryAfter {
		cooldown = min(*resp.retryAfter, rc.MaxCooldown)
	}
	if resp.throttled() && (cooldown > 0 || resp.factor > 0) {
		in := store.ThrottleInput{
			Now: now, DispatchedAt: att.DispatchTime, Status: resp.status, TaskID: t.ID, Factor: resp.factor,
		}
		if cooldown > 0 {
			in.CooldownUntil = now.Add(cooldown)
		}
		tq, err := d.st.Throttle(ctx, q.ID, in)
		if err != nil {
			d.log.Error("throttle queue", "queue", t.Queue, "task", t.ID, "err", err)
		} else {
			snap = &tq
			q = tq
		}
	}

	if uncounted && t.RetryAfterRetries >= rc.ResolvedMaxRetryAfterRetries() {
		d.fail(ctx, t, q, att, now, deadLetterRetryAfterLimit)
		return snap
	}

	backoff := Backoff(rc, counted)
	if withRetryAfter && *resp.retryAfter > 0 {
		backoff = max(cooldown, min(*resp.retryAfter, rc.MaxBackoff))
	}
	next := now.Add(backoff)
	var cooldownEnd time.Time
	if q.Throttle.CooldownUntil != nil {
		cooldownEnd = *q.Throttle.CooldownUntil
	}
	if withRetryAfter && cooldownEnd.After(next) {
		// Other responses extended the cooldown: retry when it ends.
		next = cooldownEnd
	}

	// Expire instead of scheduling an attempt that could not start before
	// expires_at (the queue's cooldown holds every delivery until it ends).
	if t.ExpiresAt != nil {
		start := next
		if cooldownEnd.After(start) {
			start = cooldownEnd
		}
		if !start.Before(*t.ExpiresAt) {
			ok, err := d.st.FinishAttempt(ctx, now, t.PK, t.LeaseToken, att, store.OutcomeExpired, time.Time{})
			if err != nil {
				d.log.Error("finish attempt", "queue", t.Queue, "task", t.ID, "err", err)
				return snap
			}
			if ok {
				d.met.TasksExpired.Inc()
				d.log.Info("task expired before its next attempt", "queue", t.Queue, "task", t.ID,
					"next_attempt", start, "expires_at", *t.ExpiresAt)
				if q.DeadLetterQueue != "" {
					d.deadLetter(ctx, t, q, deadLetterInfo{finalStatus: attemptStatus(att), reason: deadLetterExpired}, now)
				}
			}
			return snap
		}
	}

	att.Uncounted = uncounted
	ok, err := d.st.FinishAttempt(ctx, now, t.PK, t.LeaseToken, att, store.OutcomeRetry, next)
	if err != nil {
		d.log.Error("finish attempt", "queue", t.Queue, "task", t.ID, "err", err)
		return snap
	}
	if ok {
		d.met.RetriesTotal.Inc()
	}
	return snap
}

// fail ends the task as failed and dead-letters it when the queue has a DLQ.
func (d *Dispatcher) fail(ctx context.Context, t store.Task, q store.Queue, att store.Attempt, now time.Time, reason string) {
	ok, err := d.st.FinishAttempt(ctx, now, t.PK, t.LeaseToken, att, store.OutcomeFailed, time.Time{})
	if err != nil {
		d.log.Error("finish attempt", "queue", t.Queue, "task", t.ID, "err", err)
		return
	}
	if !ok {
		return
	}
	d.log.Info("task failed permanently", "queue", t.Queue, "task", t.ID,
		"attempts", t.DispatchCount, "last_status", att.ResponseStatus, "error", att.ErrorKind, "reason", reason)
	if q.DeadLetterQueue != "" {
		d.deadLetter(ctx, t, q, deadLetterInfo{finalStatus: attemptStatus(att), reason: reason}, now)
	}
}

func attemptStatus(att store.Attempt) string {
	if att.ResponseStatus != 0 {
		return strconv.Itoa(att.ResponseStatus)
	}
	return att.ErrorKind
}

type deadLetterInfo struct {
	finalStatus string // X-Pushq-Deadletter-Final-Status; "" = omitted
	reason      string // X-Pushq-Deadletter-Reason; "" = omitted (ordinary failure)
}

// deadLetter copies a task that failed or expired into the queue's DLQ with
// provenance headers.
func (d *Dispatcher) deadLetter(ctx context.Context, t store.Task, q store.Queue, info deadLetterInfo, now time.Time) {
	headers := map[string]string{}
	for k, v := range t.Headers {
		headers[k] = v
	}
	headers["X-Pushq-Deadletter-Source-Queue"] = store.DisplayQueueName(t.Queue)
	headers["X-Pushq-Deadletter-Task-Id"] = t.ID
	if info.finalStatus != "" {
		headers["X-Pushq-Deadletter-Final-Status"] = info.finalStatus
	}
	if info.reason != "" {
		headers["X-Pushq-Deadletter-Reason"] = info.reason
	}

	_, err := d.st.CreateTask(ctx, store.NewTask{
		Queue:            q.DeadLetterQueue,
		URL:              t.URL,
		Method:           t.Method,
		Headers:          headers,
		Body:             t.Body,
		DispatchDeadline: t.DispatchDeadline,
		ScheduleTime:     now,
	}, now)
	if err != nil {
		d.log.Error("dead-letter failed", "queue", t.Queue, "task", t.ID,
			"dead_letter_queue", q.DeadLetterQueue, "err", err)
		return
	}
	d.met.DeadLettered.Inc()
}

func classifyErr(err error) string {
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return store.ErrKindDNS
	}
	var tlsRecordErr tls.RecordHeaderError
	var certErr *tls.CertificateVerificationError
	if errors.As(err, &tlsRecordErr) || errors.As(err, &certErr) {
		return store.ErrKindTLS
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return store.ErrKindTimeout
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return store.ErrKindTimeout
	}
	return store.ErrKindConnect
}

func codeClass(status int) string {
	switch {
	case status >= 200 && status < 300:
		return "2xx"
	case status >= 300 && status < 400:
		return "3xx"
	case status >= 400 && status < 500:
		return "4xx"
	default:
		return "5xx"
	}
}

// parseRetryAfter handles both delta-seconds and HTTP-date forms.
func parseRetryAfter(v string, now time.Time) *time.Duration {
	if v == "" {
		return nil
	}
	if secs, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
		if secs < 0 {
			return nil
		}
		d := time.Duration(secs) * time.Second
		if d > maxRetryAfterH {
			d = maxRetryAfterH
		}
		return &d
	}
	if t, err := http.ParseTime(v); err == nil {
		d := t.Sub(now)
		if d < 0 {
			d = 0
		}
		if d > maxRetryAfterH {
			d = maxRetryAfterH
		}
		return &d
	}
	return nil
}

// parseRateFactor reads Pushq-Rate-Factor: a number strictly between 0 and 1.
// Anything else is ignored (0).
func parseRateFactor(v string) float64 {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil || !(f > 0 && f < 1) {
		return 0
	}
	return f
}

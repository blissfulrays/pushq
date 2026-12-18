package pushq

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	mrand "math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// RetryConfig controls the client's automatic retries of requests that fail
// because of pushq or the network (see the README's Retries section).
// Retries are on by default with MaxElapsed 30s, InitialDelay 500ms and
// MaxDelay 10s.
type RetryConfig struct {
	// MaxElapsed is the total time budget for one call, attempts and waits
	// included. A retry that would end after it is not made, and the last
	// error is returned. 0 (or negative) disables retries.
	MaxElapsed time.Duration
	// InitialDelay is the backoff base: the wait before retry n is random in
	// [0, min(MaxDelay, InitialDelay*2^n)]. 0 means 500ms.
	InitialDelay time.Duration
	// MaxDelay caps one backoff wait. 0 means 10s.
	MaxDelay time.Duration
}

const (
	defaultMaxElapsed   = 30 * time.Second
	defaultInitialDelay = 500 * time.Millisecond
	defaultMaxDelay     = 10 * time.Second
	defaultTimeout      = 30 * time.Second
)

var defaultRetry = RetryConfig{MaxElapsed: defaultMaxElapsed, InitialDelay: defaultInitialDelay, MaxDelay: defaultMaxDelay}

// WithRetry sets the retry policy. Zero InitialDelay/MaxDelay take their
// defaults; MaxElapsed 0 disables retries (same as WithoutRetry).
func WithRetry(cfg RetryConfig) Option {
	if cfg.InitialDelay <= 0 {
		cfg.InitialDelay = defaultInitialDelay
	}
	if cfg.MaxDelay <= 0 {
		cfg.MaxDelay = defaultMaxDelay
	}
	return func(c *Client) { c.retry = cfg }
}

// WithoutRetry disables automatic retries: every call makes one attempt.
func WithoutRetry() Option { return WithRetry(RetryConfig{}) }

// retryClass says which failures a call may retry.
type retryClass int

const (
	// retrySafe: transport failures, 429, 500, 502, 503, 504.
	retrySafe retryClass = iota
	// retryNotSent: only failures where the request never reached the
	// server (connection refused, DNS), and 429 (not executed).
	retryNotSent
)

// call sends one API request with retries. mayHaveApplied reports whether
// an earlier attempt failed in a way that may have reached the server (not
// refused/DNS, not 429), so a 409/404 may be that attempt's doing.
func (c *Client) call(ctx context.Context, class retryClass, method, path string, body any, out any) (mayHaveApplied bool, err error) {
	r, err := c.callStats(ctx, class, method, path, body, out)
	return r.mayHaveApplied, err
}

// callResult describes the attempts of one call.
type callResult struct {
	// mayHaveApplied: a retried attempt may have reached the server.
	mayHaveApplied bool
	// reached: any failed attempt, the last one included, may have reached
	// the server.
	reached bool
	// attempts is the number of requests sent.
	attempts int
	// lastErr and lastRes are the last attempt's error and how it failed
	// (the call itself may end with ctx.Err() while waiting to retry).
	lastErr error
	lastRes attemptResult
}

// callStats is call, also reporting how the attempts went.
func (c *Client) callStats(ctx context.Context, class retryClass, method, path string, body any, out any) (r callResult, err error) {
	var payload []byte
	if body != nil {
		if payload, err = json.Marshal(body); err != nil {
			return r, err
		}
	}
	start := time.Now()
	for n := 0; ; n++ {
		res, err := c.attempt(ctx, method, path, payload, body != nil, out)
		r.attempts++
		if err == nil {
			return r, nil
		}
		r.lastErr, r.lastRes = err, res
		reached := couldHaveReached(err, res)
		r.reached = r.reached || reached
		delay, ok := c.retryDelay(ctx, class, err, res, n, start)
		if !ok {
			return r, err
		}
		r.mayHaveApplied = r.mayHaveApplied || reached
		t := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			t.Stop()
			return r, ctx.Err()
		case <-t.C:
		}
	}
}

// couldHaveReached reports whether a failed attempt may have reached the
// server: anything but a refused/unresolvable connection or a 429.
func couldHaveReached(err error, res attemptResult) bool {
	return !(res.transport && definitelyNotSent(err)) && !isStatus(err, http.StatusTooManyRequests)
}

// deferrable reports whether a call that ended with err failed because pushq
// was unreachable or failing (transport error, 429, 500, 502, 503, 504), so
// the fallback store may keep the task. Caller cancellation never is.
func deferrable(err error, r callResult) bool {
	if err == nil || errors.Is(err, context.Canceled) || r.lastErr == nil {
		return false
	}
	var pe *Error
	if asErr(r.lastErr, &pe) {
		switch pe.Status {
		case http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusBadGateway,
			http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			return true
		}
		return false
	}
	return r.lastRes.transport && retryableTransport(r.lastErr)
}

// attemptResult describes how an attempt failed.
type attemptResult struct {
	// retryAfter is the response's Retry-After, or -1.
	retryAfter time.Duration
	// transport: the request or response failed on the connection (no
	// complete HTTP response).
	transport bool
}

// isStatus reports whether err is a pushq *Error with the given status.
func isStatus(err error, status int) bool {
	var pe *Error
	return asErr(err, &pe) && pe.Status == status
}

// retryDelay decides whether attempt n's error is retried and how long to
// wait first.
func (c *Client) retryDelay(ctx context.Context, class retryClass, err error, res attemptResult, n int, start time.Time) (time.Duration, bool) {
	if c.retry.MaxElapsed <= 0 || ctx.Err() != nil {
		return 0, false
	}
	useRetryAfter := false
	var pe *Error
	switch {
	case errors.As(err, &pe):
		switch pe.Status {
		case http.StatusTooManyRequests:
			useRetryAfter = true
		case http.StatusServiceUnavailable:
			if class != retrySafe {
				return 0, false
			}
			useRetryAfter = true
		case http.StatusInternalServerError, http.StatusBadGateway, http.StatusGatewayTimeout:
			if class != retrySafe {
				return 0, false
			}
		default:
			return 0, false
		}
	case !res.transport:
		return 0, false // e.g. an undecodable 2xx body
	case class == retrySafe && retryableTransport(err):
	case class == retryNotSent && definitelyNotSent(err):
	default:
		return 0, false
	}
	delay := backoff(c.retry, n)
	if useRetryAfter && res.retryAfter >= 0 {
		delay = res.retryAfter
	}
	if time.Since(start)+delay > c.retry.MaxElapsed {
		return 0, false
	}
	if dl, ok := ctx.Deadline(); ok && time.Now().Add(delay).After(dl) {
		return 0, false
	}
	return delay, true
}

// backoff is exponential with full jitter: random in [0, min(max, initial*2^n)].
func backoff(cfg RetryConfig, n int) time.Duration {
	ceil := cfg.MaxDelay
	if n < 32 {
		if d := cfg.InitialDelay << n; d > 0 && d < ceil {
			ceil = d
		}
	}
	if ceil <= 0 {
		return 0
	}
	return time.Duration(mrand.Int64N(int64(ceil) + 1))
}

// retryableTransport reports whether a transport failure is worth
// retrying. Connection refused/reset/closed, DNS, TLS handshake and timeout
// failures are; a certificate that fails verification and requests that can
// never be sent (bad URL scheme, missing host, invalid header) are not.
func retryableTransport(err error) bool {
	if errors.Is(err, context.Canceled) {
		return false
	}
	var cve *tls.CertificateVerificationError
	if errors.As(err, &cve) {
		return false
	}
	var ue *url.Error
	if errors.As(err, &ue) {
		msg := ue.Err.Error()
		for _, permanent := range []string{"unsupported protocol scheme", "no Host in request URL", "invalid header field"} {
			if strings.Contains(msg, permanent) {
				return false
			}
		}
	}
	return true
}

// definitelyNotSent reports whether the request never reached the server:
// the connection could not be opened (refused, DNS failure).
func definitelyNotSent(err error) bool {
	var dns *net.DNSError
	if errors.As(err, &dns) || errors.Is(err, syscall.ECONNREFUSED) {
		return true
	}
	var oe *net.OpError
	return errors.As(err, &oe) && oe.Op == "dial"
}

// parseRetryAfter reads a Retry-After header (delay seconds or HTTP date);
// -1 when absent or unparseable.
func parseRetryAfter(v string, now time.Time) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return -1
	}
	if s, err := strconv.ParseInt(v, 10, 64); err == nil {
		if s < 0 {
			s = 0
		}
		if s > int64(24*time.Hour/time.Second) {
			s = int64(24 * time.Hour / time.Second)
		}
		return time.Duration(s) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := t.Sub(now); d > 0 {
			return d
		}
		return 0
	}
	return -1
}

// newUUIDv7 returns a lowercase, hyphenated UUIDv7 (RFC 9562): 48-bit unix
// ms timestamp, version 7, variant 10, the rest random.
func newUUIDv7() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[6:]); err != nil {
		return "", err
	}
	ms := uint64(time.Now().UnixMilli())
	for i := 0; i < 6; i++ {
		b[i] = byte(ms >> (40 - 8*i))
	}
	b[6] = 0x70 | b[6]&0x0f
	b[8] = 0x80 | b[8]&0x3f
	var s [36]byte
	hex.Encode(s[0:8], b[0:4])
	s[8] = '-'
	hex.Encode(s[9:13], b[4:6])
	s[13] = '-'
	hex.Encode(s[14:18], b[6:8])
	s[18] = '-'
	hex.Encode(s[19:23], b[8:10])
	s[23] = '-'
	hex.Encode(s[24:], b[10:])
	return string(s[:]), nil
}

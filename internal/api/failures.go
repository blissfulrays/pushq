package api

import (
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/blissfulrays/pushq/internal/api/types"
	"github.com/blissfulrays/pushq/internal/store"
)

// Failed tasks across queues: GET /v1/tasks lists them, GET /v1/tasks:failures
// groups them by their last response so common errors stand out.

const (
	defaultFailureWindow   = time.Hour
	defaultFailureMaxTasks = 20000
	maxFailureMaxTasks     = 200000
	defaultFailureGroups   = 50
	maxFailureGroups       = 500
	failureTopQueues       = 5
	failureExamples        = 3
)

// failedOpts reads the query parameters GET /v1/tasks and
// GET /v1/tasks:failures share. defSince applies when since is absent.
func (s *Server) failedOpts(r *http.Request, defSince time.Duration) (store.ListFailedTasksOpts, error) {
	qp := r.URL.Query()
	now := s.Now()
	opts := store.ListFailedTasksOpts{
		QueuePrefix: teamPrefix(r) + qp.Get("queue_prefix"),
		RootOnly:    rootOnly(r),
		State:       store.TaskFailed,
	}
	switch st := qp.Get("state"); st {
	case "", "failed":
	case "expired":
		opts.State = store.TaskExpired
	default:
		return opts, errf("state must be failed or expired")
	}
	var err error
	if opts.Since, err = parseWhen(qp.Get("since"), now); err != nil {
		return opts, errf("since: %v", err)
	}
	if opts.Since.IsZero() && defSince > 0 {
		opts.Since = now.Add(-defSince)
	}
	if opts.Until, err = parseWhen(qp.Get("until"), now); err != nil {
		return opts, errf("until: %v", err)
	}
	if !opts.Since.IsZero() && !opts.Until.IsZero() && !opts.Since.Before(opts.Until) {
		return opts, errf("since must be before until")
	}
	return opts, nil
}

// parseWhen reads an RFC 3339 time or a duration before now ("90m", "6h",
// "7d"). "" is the zero time.
func parseWhen(v string, now time.Time) (time.Time, error) {
	if v == "" {
		return time.Time{}, nil
	}
	if t, err := time.Parse(time.RFC3339Nano, v); err == nil {
		return t.UTC(), nil
	}
	var d time.Duration
	if days, ok := strings.CutSuffix(v, "d"); ok {
		n, err := strconv.Atoi(days)
		if err != nil {
			return time.Time{}, errf("want an RFC 3339 time or a duration such as 30m, 6h or 7d, got %q", v)
		}
		d = time.Duration(n) * 24 * time.Hour
	} else {
		var err error
		if d, err = time.ParseDuration(v); err != nil {
			return time.Time{}, errf("want an RFC 3339 time or a duration such as 30m, 6h or 7d, got %q", v)
		}
	}
	if d <= 0 {
		return time.Time{}, errf("duration must be positive, got %q", v)
	}
	return now.Add(-d), nil
}

func intParam(r *http.Request, name string, def, max int) (int, error) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return 0, errf("%s must be a positive integer", name)
	}
	return min(n, max), nil
}

func (s *Server) handleFailedTaskList(w http.ResponseWriter, r *http.Request) {
	opts, err := s.failedOpts(r, 0)
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	qp := r.URL.Query()
	opts.PageToken = qp.Get("page_token")
	opts.View = store.ViewBasic
	if qp.Get("view") == "full" {
		opts.View = store.ViewFull
	}
	if opts.PageSize, err = intParam(r, "page_size", 100, 1000); err != nil {
		s.writeErr(w, r, err)
		return
	}
	tasks, next, err := s.Store.ListFailedTasks(r.Context(), opts)
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	out := types.TaskList{Tasks: []types.TaskResponse{}, NextPageToken: next}
	for _, t := range tasks {
		out.Tasks = append(out.Tasks, taskOut(r, t))
	}
	writeJSON(w, http.StatusOK, out)
}

type failureAcc struct {
	group  types.FailureGroup
	queues map[string]int
}

func (s *Server) handleFailureSummary(w http.ResponseWriter, r *http.Request) {
	opts, err := s.failedOpts(r, defaultFailureWindow)
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	maxTasks, err := intParam(r, "max_tasks", defaultFailureMaxTasks, maxFailureMaxTasks)
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	limit, err := intParam(r, "limit", defaultFailureGroups, maxFailureGroups)
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	normalize := true
	switch r.URL.Query().Get("normalize") {
	case "", "true":
	case "false":
		normalize = false
	default:
		s.writeErr(w, r, errf("normalize must be true or false"))
		return
	}

	until := opts.Until
	if until.IsZero() {
		until = s.Now()
		opts.Until = until
	}
	out := types.FailureSummary{State: string(opts.State), Since: opts.Since, Until: until, Complete: true}
	groups := map[string]*failureAcc{}

	opts.View = store.ViewBasic
	for {
		opts.PageSize = min(1000, maxTasks-out.Scanned)
		tasks, next, err := s.Store.ListFailedTasks(r.Context(), opts)
		if err != nil {
			s.writeErr(w, r, err)
			return
		}
		for _, t := range tasks {
			out.Scanned++
			finished := until
			if t.FinishedAt != nil {
				finished = *t.FinishedAt
			}
			out.OldestScannedAt = &finished
			queue := outName(r, t.Queue)
			msg := t.LastError
			if normalize {
				msg = normalizeError(msg)
			}
			key := strconv.Itoa(t.LastStatus) + "\x00" + msg
			acc := groups[key]
			if acc == nil {
				// Tasks arrive newest first: the first one seen sets LastFinishedAt.
				acc = &failureAcc{
					group: types.FailureGroup{Status: t.LastStatus, Error: msg, LastFinishedAt: finished,
						TopQueues: []types.FailureQueue{}, Examples: []types.FailureExample{}},
					queues: map[string]int{},
				}
				groups[key] = acc
			}
			acc.group.Count++
			acc.group.FirstFinishedAt = finished
			acc.queues[queue]++
			if len(acc.group.Examples) < failureExamples {
				acc.group.Examples = append(acc.group.Examples, types.FailureExample{
					Queue: queue, TaskID: t.ID, FinishedAt: finished, Error: t.LastError})
			}
		}
		if next == "" {
			break
		}
		if out.Scanned >= maxTasks {
			out.Complete = false
			break
		}
		opts.PageToken = next
	}

	all := make([]*failureAcc, 0, len(groups))
	for _, acc := range groups {
		acc.group.Queues = len(acc.queues)
		acc.group.TopQueues = topQueues(acc.queues, failureTopQueues)
		all = append(all, acc)
	}
	sort.Slice(all, func(i, j int) bool {
		a, b := all[i].group, all[j].group
		if a.Count != b.Count {
			return a.Count > b.Count
		}
		return a.LastFinishedAt.After(b.LastFinishedAt)
	})
	out.Groups = []types.FailureGroup{}
	for i, acc := range all {
		if i == limit {
			out.OtherGroups = len(all) - limit
			break
		}
		out.Groups = append(out.Groups, acc.group)
	}
	writeJSON(w, http.StatusOK, out)
}

func topQueues(counts map[string]int, n int) []types.FailureQueue {
	out := make([]types.FailureQueue, 0, len(counts))
	for q, c := range counts {
		out = append(out, types.FailureQueue{Queue: q, Count: c})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Count != out[j].Count {
			return out[i].Count > out[j].Count
		}
		return out[i].Queue < out[j].Queue
	})
	if len(out) > n {
		out = out[:n]
	}
	return out
}

var (
	uuidRe  = regexp.MustCompile(`[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`)
	timeRe  = regexp.MustCompile(`\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:?\d{2})?`)
	tokenRe = regexp.MustCompile(`[A-Za-z0-9_-]{16,}`)
	longNum = regexp.MustCompile(`\d{8,}`)
	letter  = regexp.MustCompile(`[A-Za-z]`)
	digit   = regexp.MustCompile(`\d`)
)

// normalizeError replaces the parts of an error that differ from task to
// task (UUIDs, timestamps, mixed letter-and-digit tokens of 16+ characters,
// numbers of 8+ digits) with placeholders, so the same failure for different
// tasks groups together. Shorter numbers stay: they are usually status or
// error codes (Meta's error subcodes have up to 7 digits).
func normalizeError(s string) string {
	s = uuidRe.ReplaceAllString(s, "<uuid>")
	s = timeRe.ReplaceAllString(s, "<time>")
	s = tokenRe.ReplaceAllStringFunc(s, func(tok string) string {
		if letter.MatchString(tok) && digit.MatchString(tok) {
			return "<id>"
		}
		return tok
	})
	return longNum.ReplaceAllString(s, "<n>")
}

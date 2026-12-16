package api

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/blissfulrays/pushq/internal/api/types"
	"github.com/blissfulrays/pushq/internal/store"
)

const maxBatchTasks = 500

// QueueResultHeader tells a caller that sent create_queue whether the queue
// was "created" by this request or already "existing".
const QueueResultHeader = "X-Pushq-Queue"

// enqueueTarget is the queue an enqueue writes to. When the queue is missing
// and the request carries create_queue, q is unset and plan holds the queue
// to create once the tasks have validated.
type enqueueTarget struct {
	q       store.Queue
	plan    *store.QueueUpsert
	created bool
}

func (t enqueueTarget) hasBaseURL() bool {
	if t.plan != nil {
		return t.plan.Target.BaseURL != ""
	}
	return t.q.Target.BaseURL != ""
}

// resolveEnqueueQueue looks up the request's queue. A create_queue config is
// validated even when the queue exists, so a bad config fails on the first
// call rather than on the first call that happens to create the queue.
func (s *Server) resolveEnqueueQueue(r *http.Request, cfg *types.QueuePut) (enqueueTarget, error) {
	var plan *store.QueueUpsert
	if cfg != nil {
		u, err := queuePutToUpsert(queueParam(r), *cfg)
		if err != nil {
			return enqueueTarget{}, errf("create_queue: %v", err)
		}
		mapUpsert(r, &u)
		u.KeepSecret = false
		plan = &u
	}
	q, err := s.Store.GetQueue(r.Context(), inName(r, queueParam(r)))
	if err == nil {
		return enqueueTarget{q: q}, nil
	}
	if plan != nil && errors.Is(err, store.ErrNotFound) {
		return enqueueTarget{plan: plan}, nil
	}
	return enqueueTarget{}, err
}

// ensureQueue creates a planned queue. Losing a race with another first
// enqueue to the same name is fine: the winner's queue is used.
func (s *Server) ensureQueue(r *http.Request, t *enqueueTarget) error {
	if t.plan == nil {
		return nil
	}
	q, err := s.Store.CreateQueue(r.Context(), *t.plan, s.Now())
	switch {
	case err == nil:
		t.created = true
	case errors.Is(err, store.ErrAlreadyExists):
		if q, err = s.Store.GetQueue(r.Context(), t.plan.Name); err != nil {
			return err
		}
	default:
		return err
	}
	t.q, t.plan = q, nil
	return nil
}

func setQueueResult(w http.ResponseWriter, cfg *types.QueuePut, t enqueueTarget) {
	if cfg == nil {
		return
	}
	if t.created {
		w.Header().Set(QueueResultHeader, "created")
	} else {
		w.Header().Set(QueueResultHeader, "existing")
	}
}

func (s *Server) handleTaskCreate(w http.ResponseWriter, r *http.Request) {
	queue := inName(r, queueParam(r))
	var body types.TaskCreate
	// Body limit: task body is base64 (4/3 overhead) plus envelope.
	if err := s.decodeJSON(w, r, &body, s.Limits.MaxBodyBytes*2+(64<<10)); err != nil {
		s.writeErr(w, r, err)
		return
	}
	target, err := s.resolveEnqueueQueue(r, body.CreateQueue)
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	now := s.Now()
	// Validate the task before creating anything, so a bad task never
	// leaves an empty queue behind.
	nt, err := taskCreateToNewTask(queue, body, s.Limits, target.hasBaseURL(), now)
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	planned := target.plan != nil
	if err := s.ensureQueue(r, &target); err != nil {
		s.writeErr(w, r, err)
		return
	}
	if planned && !target.created {
		// Another request created the queue first, maybe with another
		// target: validate against the queue that exists.
		if nt, err = taskCreateToNewTask(queue, body, s.Limits, target.hasBaseURL(), now); err != nil {
			s.writeErr(w, r, err)
			return
		}
	}
	t, err := s.Store.CreateTask(r.Context(), nt, now)
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	setQueueResult(w, body.CreateQueue, target)
	writeJSON(w, http.StatusCreated, taskOut(r, t))
}

func (s *Server) handleTaskBatch(w http.ResponseWriter, r *http.Request) {
	queue := inName(r, queueParam(r))
	var body types.TaskBatchCreate
	if err := s.decodeJSON(w, r, &body, 8<<20); err != nil {
		s.writeErr(w, r, err)
		return
	}
	if len(body.Tasks) == 0 {
		s.writeErr(w, r, errf("tasks must not be empty"))
		return
	}
	if len(body.Tasks) > maxBatchTasks {
		s.writeErr(w, r, errf("batch exceeds %d tasks", maxBatchTasks))
		return
	}
	target, err := s.resolveEnqueueQueue(r, body.CreateQueue)
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	now := s.Now()

	results := make([]types.BatchResult, len(body.Tasks))
	var newTasks []store.NewTask
	var newIdx []int
	validate := func() {
		newTasks, newIdx = newTasks[:0], newIdx[:0]
		for i, dto := range body.Tasks {
			results[i] = types.BatchResult{}
			if dto.CreateQueue != nil {
				results[i] = types.BatchResult{Index: i, Error: s.batchError(r,
					errf("create_queue goes on the batch, not on individual tasks"))}
				continue
			}
			nt, err := taskCreateToNewTask(queue, dto, s.Limits, target.hasBaseURL(), now)
			if err != nil {
				results[i] = types.BatchResult{Index: i, Error: s.batchError(r, err)}
				continue
			}
			newTasks = append(newTasks, nt)
			newIdx = append(newIdx, i)
		}
	}
	validate()

	if len(newTasks) > 0 {
		// Only create the queue when at least one task will go into it.
		planned := target.plan != nil
		if err := s.ensureQueue(r, &target); err != nil {
			s.writeErr(w, r, err)
			return
		}
		if planned && !target.created {
			validate() // lost a create race: validate against the real queue
		}
	}
	if len(newTasks) > 0 {
		created, err := s.Store.CreateTasks(r.Context(), newTasks, now)
		if err != nil {
			s.writeErr(w, r, err)
			return
		}
		for j, res := range created {
			i := newIdx[j]
			if res.Err != nil {
				results[i] = types.BatchResult{Index: i, Error: s.batchError(r, res.Err)}
			} else {
				t := taskOut(r, res.Task)
				results[i] = types.BatchResult{Index: i, Task: &t}
			}
		}
	}
	setQueueResult(w, body.CreateQueue, target)
	writeJSON(w, http.StatusOK, types.BatchResponse{Results: results})
}

func (s *Server) batchError(r *http.Request, err error) *types.BatchError {
	code := CodeInternal
	switch {
	case isBadRequest(err):
		code = CodeInvalidArgument
	case isStoreErr(err, store.ErrAlreadyExists):
		code = CodeAlreadyExists
	case isStoreErr(err, store.ErrNotFound):
		code = CodeNotFound
	case isStoreErr(err, store.ErrFailedPrecondition):
		code = CodeFailedPrecondition
	}
	if code == CodeInternal {
		// Don't leak driver/SQL error text to clients; log it instead.
		s.Log.Error("batch item failed", "path", r.URL.Path, "err", err)
		return &types.BatchError{Code: code, Detail: "internal error"}
	}
	return &types.BatchError{Code: code, Detail: scrub(r, err.Error())}
}

func (s *Server) handleTaskGet(w http.ResponseWriter, r *http.Request) {
	view := store.ViewBasic
	if r.URL.Query().Get("view") == "full" {
		view = store.ViewFull
	}
	t, err := s.Store.GetTask(r.Context(), inName(r, queueParam(r)), taskParam(r), view)
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, taskOut(r, t))
}

func (s *Server) handleTaskList(w http.ResponseWriter, r *http.Request) {
	qp := r.URL.Query()
	opts := store.ListTasksOpts{
		Queue:     inName(r, queueParam(r)),
		IDPrefix:  qp.Get("id_prefix"),
		PageToken: qp.Get("page_token"),
		View:      store.ViewBasic,
	}
	if qp.Get("view") == "full" {
		opts.View = store.ViewFull
	}
	switch st := qp.Get("state"); st {
	case "":
	case "pending", "succeeded", "failed", "expired":
		opts.State = store.TaskState(st)
	case "running":
		opts.State = store.TaskLeased
	default:
		s.writeErr(w, r, errf("state must be pending, running, succeeded, failed, or expired"))
		return
	}
	if v := qp.Get("page_size"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			s.writeErr(w, r, errf("page_size must be an integer"))
			return
		}
		opts.PageSize = n
	}
	tasks, next, err := s.Store.ListTasks(r.Context(), opts)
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

func (s *Server) handleTaskDelete(w http.ResponseWriter, r *http.Request) {
	err := s.Store.DeleteTask(r.Context(), inName(r, queueParam(r)), taskParam(r), s.Now())
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleTaskRun(w http.ResponseWriter, r *http.Request) {
	t, err := s.Store.ForceRun(r.Context(), inName(r, queueParam(r)), taskParam(r), s.Now())
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, taskOut(r, t))
}

func (s *Server) handleAttemptsList(w http.ResponseWriter, r *http.Request) {
	attempts, err := s.Store.ListAttempts(r.Context(), inName(r, queueParam(r)), taskParam(r))
	if err != nil {
		s.writeErr(w, r, err)
		return
	}
	out := types.AttemptList{Attempts: []types.AttemptResponse{}}
	for _, a := range attempts {
		out.Attempts = append(out.Attempts, types.AttemptResponse{
			Number:         a.Number,
			DispatchTime:   a.DispatchTime,
			ResponseTime:   a.ResponseTime,
			ResponseStatus: a.ResponseStatus,
			ErrorKind:      a.ErrorKind,
			ErrorSnippet:   a.ErrorSnippet,
			DurationMS:     a.Duration.Milliseconds(),
		})
	}
	writeJSON(w, http.StatusOK, out)
}

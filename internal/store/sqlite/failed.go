package sqlite

import (
	"context"

	"github.com/blissfulrays/pushq/internal/store"
)

func (s *Store) ListFailedTasks(ctx context.Context, opts store.ListFailedTasksOpts) ([]store.Task, string, error) {
	size := store.FailedPageSize(opts.PageSize)
	view := opts.View
	if view == "" {
		view = store.ViewBasic
	}
	query := `SELECT ` + taskCols(view) + ` FROM tasks t JOIN queues q ON q.id = t.queue_id
		WHERE t.state = 'failed' AND ` + notPurged
	var args []any
	if opts.State == store.TaskExpired {
		query += ` AND t.end_reason = 'expired'`
	} else {
		query += ` AND t.end_reason IS NULL`
	}
	if opts.QueuePrefix != "" {
		query += ` AND q.name LIKE ? ESCAPE '\'`
		args = append(args, escapeLike(opts.QueuePrefix)+"%")
	}
	if opts.RootOnly {
		query += ` AND q.name NOT LIKE '%:%'`
	}
	if !opts.Since.IsZero() {
		query += ` AND t.finished_at >= ?`
		args = append(args, ms(opts.Since))
	}
	if !opts.Until.IsZero() {
		query += ` AND t.finished_at < ?`
		args = append(args, ms(opts.Until))
	}
	if opts.PageToken != "" {
		c, err := store.DecodeFailedCursor(opts.PageToken)
		if err != nil {
			return nil, "", err
		}
		query += ` AND (t.finished_at < ? OR (t.finished_at = ? AND t.id < ?))`
		args = append(args, ms(c.FinishedAt), ms(c.FinishedAt), c.PK)
	}
	query += ` ORDER BY t.finished_at DESC, t.id DESC LIMIT ?`
	args = append(args, size+1)

	rows, err := s.read.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	var out []store.Task
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, "", err
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, "", err
	}
	next := ""
	if len(out) > size {
		out = out[:size]
		next = store.EncodeFailedCursor(out[len(out)-1])
	}
	return out, next, nil
}

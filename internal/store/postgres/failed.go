package postgres

import (
	"context"
	"fmt"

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
	arg := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}
	if opts.State == store.TaskExpired {
		query += ` AND t.end_reason = 'expired'`
	} else {
		query += ` AND t.end_reason IS NULL`
	}
	if opts.QueuePrefix != "" {
		query += ` AND q.name LIKE ` + arg(escapeLike(opts.QueuePrefix)+"%") + ` ESCAPE '\'`
	}
	if opts.RootOnly {
		query += ` AND q.name NOT LIKE '%:%'`
	}
	if !opts.Since.IsZero() {
		query += ` AND t.finished_at >= ` + arg(opts.Since.UTC())
	}
	if !opts.Until.IsZero() {
		query += ` AND t.finished_at < ` + arg(opts.Until.UTC())
	}
	if opts.PageToken != "" {
		c, err := store.DecodeFailedCursor(opts.PageToken)
		if err != nil {
			return nil, "", err
		}
		query += ` AND (t.finished_at, t.id) < (` + arg(c.FinishedAt) + `, ` + arg(c.PK) + `)`
	}
	query += ` ORDER BY t.finished_at DESC, t.id DESC LIMIT ` + arg(size+1)

	rows, err := s.db.QueryContext(ctx, query, args...)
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

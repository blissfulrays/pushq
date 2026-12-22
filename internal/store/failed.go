package store

import (
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// FailedCursor is the position ListFailedTasks resumes after: rows order by
// (finished_at, id) descending, so the next page holds rows strictly below it.
type FailedCursor struct {
	FinishedAt time.Time
	PK         int64
}

func EncodeFailedCursor(t Task) string {
	var at time.Time
	if t.FinishedAt != nil {
		at = *t.FinishedAt
	}
	raw := strconv.FormatInt(at.UnixNano(), 10) + ":" + strconv.FormatInt(t.PK, 10)
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func DecodeFailedCursor(token string) (FailedCursor, error) {
	bad := fmt.Errorf("%w: bad page_token", ErrFailedPrecondition)
	b, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return FailedCursor{}, bad
	}
	at, pk, ok := strings.Cut(string(b), ":")
	if !ok {
		return FailedCursor{}, bad
	}
	ns, err1 := strconv.ParseInt(at, 10, 64)
	id, err2 := strconv.ParseInt(pk, 10, 64)
	if err1 != nil || err2 != nil {
		return FailedCursor{}, bad
	}
	return FailedCursor{FinishedAt: time.Unix(0, ns).UTC(), PK: id}, nil
}

// FailedPageSize clamps a requested page size for ListFailedTasks.
func FailedPageSize(n int) int {
	switch {
	case n <= 0:
		return 100
	case n > 1000:
		return 1000
	}
	return n
}

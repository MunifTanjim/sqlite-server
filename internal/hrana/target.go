package hrana

import (
	"context"

	"github.com/MunifTanjim/sqlite-server/internal/dbmanager"
)

// Target is the database a request addresses. Handle is owned by the
// handler for the duration of the request.
type Target struct {
	DBID     string
	ReadOnly bool
	Handle   *dbmanager.Handle
}

type targetKey struct{}

func WithTarget(ctx context.Context, t Target) context.Context {
	return context.WithValue(ctx, targetKey{}, t)
}

func targetFrom(ctx context.Context) (Target, bool) {
	t, ok := ctx.Value(targetKey{}).(Target)
	return t, ok && t.Handle != nil
}

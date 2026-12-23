package hrana

import (
	"context"

	"github.com/MunifTanjim/sqlite-server/internal/dbmanager"
	"github.com/MunifTanjim/sqlite-server/internal/metering"
)

// Meter records usage and reports quota status for a database.
type Meter interface {
	Status(ctx context.Context, dbID string) (metering.Status, error)
	Record(dbID string, rowsRead, rowsWritten uint64)
}

// Target is the database a request addresses. Handle is owned by the
// handler for the duration of the request.
type Target struct {
	DBID string
	// Tenant groups databases for the per-tenant stream cap.
	Tenant   string
	ReadOnly bool
	Handle   *dbmanager.Handle
	// Meter records usage and enforces quotas. Nil disables both.
	Meter Meter
}

type targetKey struct{}

func WithTarget(ctx context.Context, t Target) context.Context {
	return context.WithValue(ctx, targetKey{}, t)
}

func targetFrom(ctx context.Context) (Target, bool) {
	t, ok := ctx.Value(targetKey{}).(Target)
	return t, ok && t.Handle != nil
}

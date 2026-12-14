package turso_test

import (
	"testing"

	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest"
	"github.com/MunifTanjim/sqlite-server/internal/engine/turso"
)

func TestConformance(t *testing.T) {
	enginetest.Run(t, turso.New())
}

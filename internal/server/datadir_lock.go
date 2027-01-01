package server

import (
	"fmt"

	"github.com/MunifTanjim/sqlite-server/internal/datadir"
)

// lockDataDir takes the data directory lock (see datadir.Lock) so that one
// server owns the data directory.
func lockDataDir(dir string) (unlock func() error, err error) {
	unlock, err = datadir.Lock(dir)
	if err != nil {
		return nil, fmt.Errorf("server: %w", err)
	}
	return unlock, nil
}

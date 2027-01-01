package backup

import (
	"fmt"
	"path"
	"strconv"
	"strings"

	"github.com/superfly/ltx"
)

// SnapshotLevel is the LTX level that holds full-database snapshots.
const SnapshotLevel = 9

// MetaKey returns the object key of a node's backed-up meta database.
func MetaKey(nodeID string) string { return "nodes/" + nodeID + "/meta.db" }

// DBRoot returns the key prefix of a database's backup.
func DBRoot(id string) string { return "dbs/" + id }

// ManifestKey returns the key of a database's manifest.
func ManifestKey(id string) string { return DBRoot(id) + "/manifest.json" }

// LTXKey returns the key of an LTX file (Litestream v0.5 layout).
func LTXKey(id string, level int, min, max uint64) string {
	return fmt.Sprintf("%s/ltx/%d/%s", DBRoot(id), level, ltx.FormatFilename(ltx.TXID(min), ltx.TXID(max)))
}

// ParseLTXKey inverts LTXKey, ignoring the database id.
func ParseLTXKey(key string) (level int, min, max uint64, ok bool) {
	dir, name := path.Split(key)
	min2, max2, err := ltx.ParseFilename(name)
	if err != nil {
		return 0, 0, 0, false
	}
	parts := strings.Split(strings.TrimSuffix(dir, "/"), "/")
	if len(parts) < 2 || parts[len(parts)-2] != "ltx" {
		return 0, 0, 0, false
	}
	level, err = strconv.Atoi(parts[len(parts)-1])
	if err != nil || level < 0 {
		return 0, 0, 0, false
	}
	return level, uint64(min2), uint64(max2), true
}

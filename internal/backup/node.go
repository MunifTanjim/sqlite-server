package backup

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// NodeMarker is the node marker, stored at NodeMarkerKey. Its presence
// shows that the bucket is the one this node has written to: the server
// creates it on the first start with backups and refuses to start when
// meta.db holds databases created with ownership records but the bucket has
// no marker. Instance and StartedAt are rewritten on every start, so a
// second process started with the same node id can be noticed.
type NodeMarker struct {
	Node      string    `json:"node"`
	Instance  string    `json:"instance"`
	StartedAt time.Time `json:"started_at"`
}

// NodeMarkerKey returns the key of a node's marker.
func NodeMarkerKey(nodeID string) string { return "nodes/" + nodeID + "/node.json" }

// ErrNoNodeMarker means the bucket has no marker for this node although
// meta.db holds databases created with ownership records.
var ErrNoNodeMarker = errors.New("bucket does not contain this node's marker: wrong bucket, region or credentials?")

// cloneWarnWindow is how recent the start time of a marker written by
// another instance must be for a start to warn of a possible second
// process with the same node id.
const cloneWarnWindow = 24 * time.Hour

// markerTimeout bounds one check of the node marker.
var markerTimeout = 10 * time.Second

// instanceFile, in the data directory, holds the instance id this data
// directory last wrote to the node marker.
const instanceFile = "node-instance"

// ReadNodeMarker returns the marker of node and the version of its object.
// It returns ErrNotExist when there is none.
func ReadNodeMarker(ctx context.Context, st Store, node string) (NodeMarker, string, error) {
	return getJSON[NodeMarker](ctx, st, NodeMarkerKey(node), "node marker")
}

// StartNodeMarker checks the node marker at startup. When the bucket has no
// marker it returns ErrNoNodeMarker if meta.db has a row with an ownership
// generation of 1 or more, and otherwise creates the marker. When the
// marker exists it rewrites its instance id and start time, and warns if
// another instance wrote it recently. Any other failure is logged and the
// check is retried in the background; until a check passes,
// NodeMarkerVerified reports false.
func (s *Service) StartNodeMarker(ctx context.Context) error {
	if s.o.NodeID == "" {
		return errors.New("backup: the node marker needs a node id")
	}
	owned, err := s.o.Meta.HasOwnedDatabases(ctx)
	if err != nil {
		return fmt.Errorf("backup: read meta database: %w", err)
	}
	s.markerMu.Lock()
	s.markerOwned = owned
	s.markerStarted = true
	s.markerMu.Unlock()
	err = s.checkNodeMarker(ctx)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrNoNodeMarker):
		return err
	}
	slog.Warn("backup: could not check the node marker; retrying in the background", "node", s.o.NodeID, "error", err)
	return nil
}

// NodeMarkerVerified reports whether the node marker was read, or created,
// in this process. Until then an absent ownership record is never taken to
// mean that the database is gone.
func (s *Service) NodeMarkerVerified() bool { return s.markerOK.Load() }

// markerPending reports whether StartNodeMarker ran and no check has passed.
func (s *Service) markerPending() bool {
	s.markerMu.Lock()
	defer s.markerMu.Unlock()
	return s.markerStarted && !s.markerOK.Load()
}

// checkNodeMarker runs one check of the node marker; see StartNodeMarker.
func (s *Service) checkNodeMarker(ctx context.Context) error {
	s.markerMu.Lock()
	defer s.markerMu.Unlock()
	if s.markerOK.Load() {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, markerTimeout)
	defer cancel()
	node := s.o.NodeID
	last := s.lastInstance()
	next := NodeMarker{Node: node, Instance: s.instance, StartedAt: s.startedAt}
	b, err := json.Marshal(next)
	if err != nil {
		return err
	}
	for attempt := 0; attempt < 3; attempt++ {
		m, version, err := ReadNodeMarker(ctx, s.raw, node)
		switch {
		case errors.Is(err, ErrNotExist):
			if s.markerOwned {
				return fmt.Errorf("node %s: %w", node, ErrNoNodeMarker)
			}
			err = s.raw.PutIfNotExist(ctx, NodeMarkerKey(node), bytes.NewReader(b))
			if errors.Is(err, ErrExists) {
				continue
			}
			if err != nil {
				return fmt.Errorf("create node marker: %w", err)
			}
			slog.Info("backup: node marker created", "node", node, "key", NodeMarkerKey(node))
		case err != nil:
			return err
		default:
			if m.Node != node {
				return fmt.Errorf("node marker %s names node %q", NodeMarkerKey(node), m.Node)
			}
			if last != "" && m.Instance != last && m.Instance != s.instance && s.o.Now().Sub(m.StartedAt) < cloneWarnWindow {
				slog.Warn("backup: the node marker was written by another instance since this data directory last started; another process may be running with the same node id",
					"node", node, "other_instance", m.Instance, "other_started_at", m.StartedAt, "last_instance", last)
			}
			err = s.raw.PutIfVersion(ctx, NodeMarkerKey(node), bytes.NewReader(b), version)
			if errors.Is(err, ErrConflict) {
				continue
			}
			if err != nil {
				return fmt.Errorf("update node marker: %w", err)
			}
		}
		if err := s.recordInstance(); err != nil {
			slog.Warn("backup: could not record the node instance in the data directory", "error", err)
		}
		s.markerOK.Store(true)
		return nil
	}
	return errors.New("backup: node marker keeps changing")
}

// lastInstance returns the instance id this data directory last wrote to
// the node marker, or "" for none.
func (s *Service) lastInstance() string {
	b, err := os.ReadFile(filepath.Join(s.o.DataDir, instanceFile))
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

// recordInstance stores this process's instance id in the data directory.
func (s *Service) recordInstance() error {
	path := filepath.Join(s.o.DataDir, instanceFile)
	return writeFileAtomic(path, path+".tmp", strings.NewReader(s.instance+"\n"))
}

func newInstanceID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b[:])
}

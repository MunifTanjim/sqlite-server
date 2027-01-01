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
// second process started with the same node id can be noticed. Bucket is a
// random id set when the marker is created and kept by every rewrite; the
// data directory records it (see bucketFile), so a marker of another
// deployment that reuses the node id is refused.
type NodeMarker struct {
	Node      string    `json:"node"`
	Instance  string    `json:"instance"`
	StartedAt time.Time `json:"started_at"`
	Bucket    string    `json:"bucket"`
}

// NodeMarkerKey returns the key of a node's marker.
func NodeMarkerKey(nodeID string) string { return "nodes/" + nodeID + "/node.json" }

// ErrNoNodeMarker means the bucket has no marker for this node although
// meta.db holds databases created with ownership records, or the data
// directory recorded a bucket id (see bucketFile).
var ErrNoNodeMarker = errors.New("bucket does not contain this node's marker: wrong bucket, region or credentials?")

// ErrWrongBucket means the bucket's marker for this node holds another
// bucket id than the one the data directory recorded, or none: the bucket is not the
// one this data directory has written to, or another deployment uses the
// same node id in it.
var ErrWrongBucket = errors.New("bucket's node marker belongs to another deployment: wrong bucket or reused node id?")

// cloneWarnWindow is how recent the start time of a marker written by
// another instance must be for a start to warn of a possible second
// process with the same node id.
const cloneWarnWindow = 24 * time.Hour

// markerTimeout bounds one check of the node marker.
var markerTimeout = 10 * time.Second

// instanceFile, in the data directory, holds the instance id this data
// directory last wrote to the node marker.
const instanceFile = "node-instance"

// bucketFile, in the data directory, holds the bucket id of the node marker
// this data directory last verified.
const bucketFile = "node-bucket"

// ReadNodeMarker returns the marker of node and the version of its object.
// It returns ErrNotExist when there is none.
func ReadNodeMarker(ctx context.Context, st Store, node string) (NodeMarker, string, error) {
	return getJSON[NodeMarker](ctx, st, NodeMarkerKey(node), "node marker")
}

// StartNodeMarker checks the node marker at startup. When the bucket has no
// marker it returns ErrNoNodeMarker if meta.db has a row with an ownership
// generation of 1 or more or the data directory recorded a bucket id, and
// otherwise creates the marker. When the data directory recorded a bucket
// id and the marker holds another one, or none, it returns ErrWrongBucket
// and writes nothing. Otherwise it rewrites the marker's instance id and
// start time, keeping its bucket id (a marker without one gets one), warns
// if another instance wrote it recently, and records the bucket id in a
// data directory that recorded none. Any other failure, including one to
// record the bucket id, is logged and the check is retried in the
// background, except that a retry finding ErrWrongBucket stops the retries;
// until a check passes, NodeMarkerVerified reports false.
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
	case errors.Is(err, ErrNoNodeMarker), errors.Is(err, ErrWrongBucket):
		return err
	}
	slog.Warn("backup: could not check the node marker; retrying in the background", "node", s.o.NodeID, "error", err)
	return nil
}

// NodeMarkerVerified reports whether the node marker was read, or created,
// in this process. Until then an absent ownership record is never taken to
// mean that the database is gone.
func (s *Service) NodeMarkerVerified() bool { return s.markerOK.Load() }

// NodeMarkerRefused reports whether a check found ErrWrongBucket, which
// stops the checks for the life of the process: the marker is never
// verified.
func (s *Service) NodeMarkerRefused() bool {
	s.markerMu.Lock()
	defer s.markerMu.Unlock()
	return s.markerWrong != nil
}

// markerPending reports whether StartNodeMarker ran, no check has passed
// and none found ErrWrongBucket.
func (s *Service) markerPending() bool {
	s.markerMu.Lock()
	defer s.markerMu.Unlock()
	return s.markerStarted && !s.markerOK.Load() && s.markerWrong == nil
}

// checkNodeMarker runs one check of the node marker; see StartNodeMarker.
func (s *Service) checkNodeMarker(ctx context.Context) error {
	s.markerMu.Lock()
	defer s.markerMu.Unlock()
	if s.markerOK.Load() {
		return nil
	}
	if s.markerWrong != nil {
		return s.markerWrong
	}
	ctx, cancel := context.WithTimeout(ctx, markerTimeout)
	defer cancel()
	node := s.o.NodeID
	last := s.lastInstance()
	recorded, err := s.recordedBucket()
	if err != nil {
		return fmt.Errorf("read %s: %w", bucketFile, err)
	}
	for attempt := 0; attempt < 3; attempt++ {
		m, version, err := ReadNodeMarker(ctx, s.raw, node)
		missing := errors.Is(err, ErrNotExist)
		switch {
		case err != nil && !missing:
			return err
		case missing && (s.markerOwned || recorded != ""):
			// A data directory that verified a marker before is not
			// pointed at a bucket without one.
			return fmt.Errorf("node %s: %w", node, ErrNoNodeMarker)
		case !missing && m.Node != node:
			return fmt.Errorf("node marker %s names node %q", NodeMarkerKey(node), m.Node)
		case !missing && recorded != "" && m.Bucket != recorded:
			theirs := m.Bucket
			if theirs == "" {
				theirs = "none"
			}
			s.markerWrong = fmt.Errorf("node %s: %w (the marker's bucket id is %s, this data directory recorded %s in %s)", node, ErrWrongBucket, theirs, recorded, bucketFile)
			return s.markerWrong
		}
		next := NodeMarker{Node: node, Instance: s.instance, StartedAt: s.startedAt, Bucket: m.Bucket}
		if next.Bucket == "" {
			// A new marker, or one written before bucket ids into a data
			// directory that recorded none.
			next.Bucket = newInstanceID()
		}
		b, err := json.Marshal(next)
		if err != nil {
			return err
		}
		if missing {
			err = s.raw.PutIfNotExist(ctx, NodeMarkerKey(node), bytes.NewReader(b))
			if errors.Is(err, ErrExists) {
				continue
			}
			if err != nil {
				return fmt.Errorf("create node marker: %w", err)
			}
			slog.Info("backup: node marker created", "node", node, "key", NodeMarkerKey(node))
		} else {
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
		// Only a data directory that recorded none records an id; a
		// failure leaves the marker unverified, and a retry finds the id
		// in the marker and records it.
		if recorded == "" {
			if err := s.recordBucket(next.Bucket); err != nil {
				return fmt.Errorf("record the bucket id in %s: %w", bucketFile, err)
			}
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

// recordedBucket returns the bucket id this data directory last verified,
// or "" for none.
func (s *Service) recordedBucket() (string, error) {
	b, err := os.ReadFile(filepath.Join(s.o.DataDir, bucketFile))
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(b)), nil
}

// recordBucket stores bucket id in the data directory.
func (s *Service) recordBucket(id string) error {
	path := filepath.Join(s.o.DataDir, bucketFile)
	return writeFileAtomic(path, path+".tmp", strings.NewReader(id+"\n"))
}

func newInstanceID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b[:])
}

package backup

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// ErrConflict is returned by PutIfVersion and UpdateOwner when the object
// changed, or was deleted, since the version was read.
var ErrConflict = errors.New("backup: object changed")

// Ownership states of a database.
const (
	OwnerOwned    = "owned"
	OwnerReleased = "released"
)

// Owner is the ownership record of a database, stored at OwnerKey. It is
// only ever written with a conditional write.
type Owner struct {
	Node       string `json:"node"`
	Generation int64  `json:"generation"`
	State      string `json:"state"`
}

// OwnerKey returns the key of a database's ownership record.
func OwnerKey(id string) string { return DBRoot(id) + "/owner.json" }

// ReadOwner returns the ownership record of id and the version of the
// object it was read from. It returns ErrNotExist when there is none.
func ReadOwner(ctx context.Context, st Store, id string) (Owner, string, error) {
	rc, version, err := st.GetVersioned(ctx, OwnerKey(id))
	if err != nil {
		return Owner{}, "", err
	}
	defer rc.Close()
	b, err := io.ReadAll(rc)
	if err != nil {
		return Owner{}, "", fmt.Errorf("read owner of %s: %w", id, err)
	}
	var o Owner
	if err := json.Unmarshal(b, &o); err != nil {
		return Owner{}, "", fmt.Errorf("decode owner of %s: %w", id, err)
	}
	return o, version, nil
}

// CreateOwner stores the first ownership record of id. It returns ErrExists,
// storing nothing, when id already has one.
func CreateOwner(ctx context.Context, st Store, id string, o Owner) error {
	b, err := encodeOwner(o)
	if err != nil {
		return err
	}
	return st.PutIfNotExist(ctx, OwnerKey(id), bytes.NewReader(b))
}

// UpdateOwner replaces the ownership record of id if it is still at
// version. It returns ErrConflict, storing nothing, when it is not.
func UpdateOwner(ctx context.Context, st Store, id string, o Owner, version string) error {
	b, err := encodeOwner(o)
	if err != nil {
		return err
	}
	return st.PutIfVersion(ctx, OwnerKey(id), bytes.NewReader(b), version)
}

func encodeOwner(o Owner) ([]byte, error) {
	if o.Node == "" {
		return nil, errors.New("backup: owner record without a node")
	}
	if o.State != OwnerOwned && o.State != OwnerReleased {
		return nil, fmt.Errorf("backup: invalid owner state %q", o.State)
	}
	return json.Marshal(o)
}

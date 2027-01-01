package backup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"

	"gocloud.dev/blob"
	_ "gocloud.dev/blob/azureblob"
	_ "gocloud.dev/blob/fileblob"
	_ "gocloud.dev/blob/gcsblob"
	_ "gocloud.dev/blob/s3blob"
	"gocloud.dev/gcerrors"
)

// ErrNotExist is returned by Get and GetRange for a missing key.
var ErrNotExist = errors.New("backup: object does not exist")

// ErrExists is returned by PutIfNotExist when the key is already stored.
var ErrExists = errors.New("backup: object exists")

// ObjectInfo describes a stored object.
type ObjectInfo struct {
	Key  string
	Size int64
}

// Store is an object store holding backup files.
type Store interface {
	Put(ctx context.Context, key string, r io.Reader) error
	// PutIfNotExist is Put that fails with ErrExists, storing nothing, when
	// key is already stored.
	PutIfNotExist(ctx context.Context, key string, r io.Reader) error
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	GetRange(ctx context.Context, key string, off, n int64) (io.ReadCloser, error)
	// List returns objects whose key starts with prefix, sorted by key.
	List(ctx context.Context, prefix string) ([]ObjectInfo, error)
	// ListDirs returns the names of the immediate child directories under
	// prefix, without the prefix or the trailing "/", sorted.
	ListDirs(ctx context.Context, prefix string) ([]string, error)
	Delete(ctx context.Context, key string) error
	// DeletePrefix deletes every key under prefix. A missing prefix is not an error.
	DeletePrefix(ctx context.Context, prefix string) error
	Close() error
}

// DefaultMaxConcurrentPuts is the upload limit used when OpenStore gets
// maxPuts <= 0.
const DefaultMaxConcurrentPuts = 64

// manifestSlots bounds concurrent manifest uploads. Manifests have their own
// lane so a backlog of data uploads cannot delay them.
const manifestSlots = 8

// OpenStore opens a bucket URL: file://, s3://, gs:// or azblob://. At most
// maxPuts uploads run at once; each may buffer several upload parts, so
// without a bound memory would grow with the number of open databases after
// an outage or a restart. maxPuts <= 0 means DefaultMaxConcurrentPuts.
func OpenStore(ctx context.Context, url string, maxPuts int) (Store, error) {
	b, err := blob.OpenBucket(ctx, url)
	if err != nil {
		return nil, fmt.Errorf("open backup store: %w", err)
	}
	if maxPuts <= 0 {
		maxPuts = DefaultMaxConcurrentPuts
	}
	return &bucketStore{b: b, slots: make(chan struct{}, maxPuts), manifest: make(chan struct{}, manifestSlots)}, nil
}

type bucketStore struct {
	b *blob.Bucket
	// slots holds one token per Put in flight.
	slots chan struct{}
	// manifest holds one token per manifest Put in flight.
	manifest chan struct{}
}

func (s *bucketStore) Put(ctx context.Context, key string, r io.Reader) error {
	return s.put(ctx, key, r, nil)
}

func (s *bucketStore) PutIfNotExist(ctx context.Context, key string, r io.Reader) error {
	return s.put(ctx, key, r, &blob.WriterOptions{IfNotExist: true})
}

func (s *bucketStore) put(ctx context.Context, key string, r io.Reader, opts *blob.WriterOptions) error {
	lane := s.slots
	if strings.HasSuffix(key, "/manifest.json") {
		lane = s.manifest
	}
	select {
	case lane <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-lane }()
	// Cancelling the context before Close discards a partial write.
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	w, err := s.b.NewWriter(wctx, key, opts)
	if err != nil {
		return mapErr(err)
	}
	if _, err := io.Copy(w, r); err != nil {
		// Close after cancel only reports the abort; the copy error is the
		// cause, and a precondition failure may surface in Write.
		cancel()
		_ = w.Close()
		return mapErr(err)
	}
	return mapErr(w.Close())
}

func (s *bucketStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	r, err := s.b.NewReader(ctx, key, nil)
	return r, mapErr(err)
}

func (s *bucketStore) GetRange(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	r, err := s.b.NewRangeReader(ctx, key, off, n, nil)
	return r, mapErr(err)
}

func (s *bucketStore) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	var out []ObjectInfo
	it := s.b.List(&blob.ListOptions{Prefix: prefix})
	for {
		o, err := it.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		out = append(out, ObjectInfo{Key: o.Key, Size: o.Size})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

func (s *bucketStore) ListDirs(ctx context.Context, prefix string) ([]string, error) {
	var out []string
	it := s.b.List(&blob.ListOptions{Prefix: prefix, Delimiter: "/"})
	for {
		o, err := it.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if o.IsDir {
			out = append(out, strings.TrimSuffix(strings.TrimPrefix(o.Key, prefix), "/"))
		}
	}
	sort.Strings(out)
	return out, nil
}

func (s *bucketStore) Delete(ctx context.Context, key string) error {
	return s.b.Delete(ctx, key)
}

func (s *bucketStore) DeletePrefix(ctx context.Context, prefix string) error {
	objs, err := s.List(ctx, prefix)
	if err != nil {
		return err
	}
	for _, o := range objs {
		if err := s.b.Delete(ctx, o.Key); err != nil && gcerrors.Code(err) != gcerrors.NotFound {
			return err
		}
	}
	return nil
}

func (s *bucketStore) Close() error { return s.b.Close() }

func mapErr(err error) error {
	if err == nil {
		return nil
	}
	switch gcerrors.Code(err) {
	case gcerrors.NotFound:
		return fmt.Errorf("%w: %w", ErrNotExist, err)
	case gcerrors.FailedPrecondition:
		return fmt.Errorf("%w: %w", ErrExists, err)
	}
	return err
}

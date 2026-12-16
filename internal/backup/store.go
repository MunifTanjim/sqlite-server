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

// ObjectInfo describes a stored object.
type ObjectInfo struct {
	Key  string
	Size int64
}

// Store is an object store holding backup files.
type Store interface {
	Put(ctx context.Context, key string, r io.Reader) error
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

// OpenStore opens a bucket URL: file://, s3://, gs:// or azblob://.
func OpenStore(ctx context.Context, url string) (Store, error) {
	b, err := blob.OpenBucket(ctx, url)
	if err != nil {
		return nil, fmt.Errorf("open backup store: %w", err)
	}
	return &bucketStore{b: b}, nil
}

type bucketStore struct{ b *blob.Bucket }

// maxConcurrentPuts bounds uploads in flight across all stores. Each Put may
// buffer several upload parts, so without a bound memory would grow with the
// number of open databases after an outage or a restart.
const maxConcurrentPuts = 16

// putSlots holds one token per Put in flight. A variable so tests can
// change it.
var putSlots = make(chan struct{}, maxConcurrentPuts)

func (s *bucketStore) Put(ctx context.Context, key string, r io.Reader) error {
	slots := putSlots
	select {
	case slots <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-slots }()
	// Cancelling the context before Close discards a partial write.
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	w, err := s.b.NewWriter(wctx, key, nil)
	if err != nil {
		return err
	}
	if _, err := io.Copy(w, r); err != nil {
		cancel()
		_ = w.Close()
		return err
	}
	return w.Close()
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
	if err != nil && gcerrors.Code(err) == gcerrors.NotFound {
		return fmt.Errorf("%w: %w", ErrNotExist, err)
	}
	return err
}

package backup

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/storage"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	azblobblob "github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"gocloud.dev/blob"
	_ "gocloud.dev/blob/azureblob"
	_ "gocloud.dev/blob/fileblob"
	_ "gocloud.dev/blob/gcsblob"
	_ "gocloud.dev/blob/s3blob"
	"gocloud.dev/gcerrors"
)

// ErrNotExist is returned by Get and GetRange for a missing key. It means
// only that the bucket answered that the object is absent: a missing,
// forbidden or moved bucket is a plain error (see objectMissing).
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
	// GetVersioned is Get that also returns the version of the object it
	// reads, for PutIfVersion. The version always matches the returned bytes.
	GetVersioned(ctx context.Context, key string) (io.ReadCloser, string, error)
	// PutIfVersion is Put that fails with ErrConflict, storing nothing, when
	// key is no longer stored at version (changed or deleted). An empty
	// version is an error.
	PutIfVersion(ctx context.Context, key string, r io.Reader, version string) error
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

// manifestSlots bounds concurrent manifest and ownership record uploads.
// They have their own lane so a backlog of data uploads cannot delay them.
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
	return &bucketStore{
		b:        b,
		file:     strings.HasPrefix(url, "file://"),
		slots:    make(chan struct{}, maxPuts),
		manifest: make(chan struct{}, manifestSlots),
	}, nil
}

type bucketStore struct {
	b *blob.Bucket
	// file is set for file:// buckets, whose conditional writes are
	// emulated; see putIfVersionFile.
	file bool
	// slots holds one token per Put in flight.
	slots chan struct{}
	// manifest holds one token per manifest Put in flight.
	manifest chan struct{}
}

func (s *bucketStore) Put(ctx context.Context, key string, r io.Reader) error {
	return s.put(ctx, key, r, nil, s.mapErr)
}

func (s *bucketStore) PutIfNotExist(ctx context.Context, key string, r io.Reader) error {
	return s.put(ctx, key, r, &blob.WriterOptions{IfNotExist: true}, s.mapErr)
}

func (s *bucketStore) PutIfVersion(ctx context.Context, key string, r io.Reader, version string) error {
	if version == "" {
		return fmt.Errorf("backup: conditional put of %s without a version", key)
	}
	if s.file {
		return s.putIfVersionFile(ctx, key, r, version)
	}
	opts := &blob.WriterOptions{BeforeWrite: func(as func(any) bool) error {
		return applyVersionCondition(as, version)
	}}
	return s.put(ctx, key, r, opts, s.mapCondErr)
}

func (s *bucketStore) put(ctx context.Context, key string, r io.Reader, opts *blob.WriterOptions, mapE func(error) error) error {
	lane := s.slots
	if strings.HasSuffix(key, "/manifest.json") || strings.HasSuffix(key, "/owner.json") {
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
		return mapE(err)
	}
	if _, err := io.Copy(w, r); err != nil {
		// Close after cancel only reports the abort; the copy error is the
		// cause, and a precondition failure may surface in Write.
		cancel()
		_ = w.Close()
		return mapE(err)
	}
	return mapE(w.Close())
}

func (s *bucketStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	r, err := s.b.NewReader(ctx, key, nil)
	return r, s.mapErr(err)
}

func (s *bucketStore) GetVersioned(ctx context.Context, key string) (io.ReadCloser, string, error) {
	if s.file {
		b, _, err := s.readFile(ctx, key)
		if err != nil {
			return nil, "", err
		}
		return io.NopCloser(bytes.NewReader(b)), md5Hex(b), nil
	}
	r, err := s.b.NewReader(ctx, key, nil)
	if err != nil {
		return nil, "", s.mapErr(err)
	}
	// The version comes from the response that carries the bytes, so it
	// cannot belong to a later write.
	v, err := versionFromReaderAs(r.As)
	if err != nil {
		r.Close()
		return nil, "", err
	}
	return r, v, nil
}

// versionFromReaderAs returns the object version of a reader: the object
// generation on GCS, the ETag on S3 and Azure.
func versionFromReaderAs(as func(any) bool) (string, error) {
	var gr *storage.Reader
	if as(&gr) {
		if gr == nil || gr.Attrs.Generation == 0 {
			return "", errors.New("backup: GCS object has no generation")
		}
		return strconv.FormatInt(gr.Attrs.Generation, 10), nil
	}
	var so s3.GetObjectOutput
	if as(&so) {
		if aws.ToString(so.ETag) == "" {
			return "", errors.New("backup: S3 object has no ETag")
		}
		return *so.ETag, nil
	}
	var ar azblobblob.DownloadStreamResponse
	if as(&ar) {
		if ar.ETag == nil || *ar.ETag == "" {
			return "", errors.New("backup: Azure blob has no ETag")
		}
		return string(*ar.ETag), nil
	}
	return "", errors.New("backup: this store does not support versioned reads")
}

// applyVersionCondition makes a write succeed only while the object is at
// version: GCS generation match, S3 If-Match, Azure If-Match.
func applyVersionCondition(as func(any) bool, version string) error {
	var oh **storage.ObjectHandle
	if as(&oh) {
		gen, err := strconv.ParseInt(version, 10, 64)
		if err != nil || gen <= 0 {
			return fmt.Errorf("backup: invalid GCS generation %q", version)
		}
		*oh = (*oh).If(storage.Conditions{GenerationMatch: gen})
		return nil
	}
	var in *transfermanager.UploadObjectInput
	if as(&in) {
		in.IfMatch = aws.String(version)
		return nil
	}
	var uo *azblob.UploadStreamOptions
	if as(&uo) {
		etag := azcore.ETag(version)
		if uo.AccessConditions == nil {
			uo.AccessConditions = &azblob.AccessConditions{}
		}
		if uo.AccessConditions.ModifiedAccessConditions == nil {
			uo.AccessConditions.ModifiedAccessConditions = &azblobblob.ModifiedAccessConditions{}
		}
		uo.AccessConditions.ModifiedAccessConditions.IfMatch = &etag
		return nil
	}
	return errors.New("backup: this store does not support conditional writes")
}

// fileCondMu serializes conditional writes to file:// buckets within the
// process; the lock file serializes them across processes.
var fileCondMu sync.Mutex

// staleLockAge is how old a lock file must be before another writer may
// break it. A holder keeps it for one small read and write, far less.
const staleLockAge = 30 * time.Second

// putIfVersionFile emulates PutIfVersion on a file:// bucket. The version is
// the MD5 of the object's bytes, compared while holding a process-local
// mutex and the lock file <key>.lock (created with O_EXCL). This backend is
// for tests and a single host only: it relies on a local file system, and
// two writes of identical bytes share a version.
func (s *bucketStore) putIfVersionFile(ctx context.Context, key string, r io.Reader, version string) error {
	fileCondMu.Lock()
	defer fileCondMu.Unlock()
	_, path, err := s.readFile(ctx, key)
	if errors.Is(err, ErrNotExist) {
		return fmt.Errorf("%w: %s does not exist", ErrConflict, key)
	}
	if err != nil {
		return err
	}
	unlock, err := lockFile(ctx, path+".lock")
	if err != nil {
		return err
	}
	defer unlock()
	cur, _, err := s.readFile(ctx, key)
	if errors.Is(err, ErrNotExist) {
		return fmt.Errorf("%w: %s does not exist", ErrConflict, key)
	}
	if err != nil {
		return err
	}
	if md5Hex(cur) != version {
		return fmt.Errorf("%w: %s", ErrConflict, key)
	}
	return s.put(ctx, key, r, nil, s.mapErr)
}

// readFile reads key from a file:// bucket and returns its file path too.
func (s *bucketStore) readFile(ctx context.Context, key string) ([]byte, string, error) {
	var path string
	r, err := s.b.NewReader(ctx, key, &blob.ReaderOptions{BeforeRead: func(as func(any) bool) error {
		var f *os.File
		if as(&f) {
			path = f.Name()
		}
		return nil
	}})
	if err != nil {
		return nil, "", s.mapErr(err)
	}
	defer r.Close()
	b, err := io.ReadAll(r)
	if err != nil {
		return nil, "", err
	}
	if path == "" {
		return nil, "", errors.New("backup: file store did not report the object path")
	}
	return b, path, nil
}

// lockFile creates path with O_EXCL, waiting while another writer holds it.
// A lock older than staleLockAge was left by a crashed writer and is broken.
// The returned function removes the lock unless it was broken meanwhile.
func lockFile(ctx context.Context, path string) (func(), error) {
	for {
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
		if err == nil {
			fi, err := f.Stat()
			f.Close()
			if err != nil {
				os.Remove(path)
				return nil, err
			}
			return func() {
				if cur, err := os.Stat(path); err == nil && os.SameFile(cur, fi) {
					os.Remove(path)
				}
			}, nil
		}
		if !errors.Is(err, fs.ErrExist) {
			return nil, err
		}
		if fi, err := os.Stat(path); err == nil && time.Since(fi.ModTime()) > staleLockAge {
			breakStaleLock(path, fi)
			continue
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// breakStaleLock removes the stale lock stale at path. It moves the file
// aside first and checks that it moved the stale lock; if another writer
// replaced the lock in between, that lock is linked back (link does not
// overwrite).
func breakStaleLock(path string, stale fs.FileInfo) {
	aside := fmt.Sprintf("%s.stale-%d-%d", path, os.Getpid(), time.Now().UnixNano())
	if err := os.Rename(path, aside); err != nil {
		return
	}
	if moved, err := os.Stat(aside); err == nil && !os.SameFile(moved, stale) {
		_ = os.Link(aside, path)
	}
	os.Remove(aside)
}

func md5Hex(b []byte) string {
	sum := md5.Sum(b)
	return hex.EncodeToString(sum[:])
}

func (s *bucketStore) GetRange(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	r, err := s.b.NewRangeReader(ctx, key, off, n, nil)
	return r, s.mapErr(err)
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
	return s.mapErr(s.b.Delete(ctx, key))
}

func (s *bucketStore) DeletePrefix(ctx context.Context, prefix string) error {
	objs, err := s.List(ctx, prefix)
	if err != nil {
		return err
	}
	for _, o := range objs {
		if err := s.mapErr(s.b.Delete(ctx, o.Key)); err != nil && !errors.Is(err, ErrNotExist) {
			return err
		}
	}
	return nil
}

func (s *bucketStore) Close() error { return s.b.Close() }

// mapErr maps a bucket error: an absent object to ErrNotExist, a failed
// create-only write to ErrExists.
func (s *bucketStore) mapErr(err error) error {
	if err == nil {
		return nil
	}
	switch gcerrors.Code(err) {
	case gcerrors.NotFound:
		if s.objectMissing(err) {
			return fmt.Errorf("%w: %w", ErrNotExist, err)
		}
		return bucketErr(err)
	case gcerrors.FailedPrecondition:
		return fmt.Errorf("%w: %w", ErrExists, err)
	}
	return err
}

// mapCondErr maps the errors of a PutIfVersion: a failed precondition (HTTP
// 412, Azure ConditionNotMet), a deleted object, or a concurrent conditional
// write on S3 mean the object is no longer at the version.
func (s *bucketStore) mapCondErr(err error) error {
	if err == nil {
		return nil
	}
	switch gcerrors.Code(err) {
	case gcerrors.FailedPrecondition:
		return fmt.Errorf("%w: %w", ErrConflict, err)
	case gcerrors.NotFound:
		if s.objectMissing(err) {
			return fmt.Errorf("%w: %w", ErrConflict, err)
		}
		return bucketErr(err)
	}
	var ae smithy.APIError
	if errors.As(err, &ae) && ae.ErrorCode() == "ConditionalRequestConflict" {
		return fmt.Errorf("%w: %w", ErrConflict, err)
	}
	return err
}

// objectMissing reports whether err, which the driver coded NotFound, says
// that the object is absent. The drivers also code NotFound a missing
// bucket, a GCS 403, an S3 301 (bucket in another region), a missing Azure
// container and an unknown Azure account; those must not read as "no
// object", since an absent ownership record can take a database from this
// node. Only the object-level shapes count: GCS ErrObjectNotExist (not
// ErrBucketNotExist), S3 NoSuchKey, Azure BlobNotFound. A file:// bucket
// reports only missing files.
//
// A GCS XML read of an object in a missing bucket also returns
// ErrObjectNotExist; the node marker (nodes/<node-id>/node.json) covers
// that case.
func (s *bucketStore) objectMissing(err error) bool {
	if s.file {
		return true
	}
	return objectMissing(err)
}

func objectMissing(err error) bool {
	if errors.Is(err, storage.ErrBucketNotExist) {
		return false
	}
	if errors.Is(err, storage.ErrObjectNotExist) {
		return true
	}
	var ae smithy.APIError
	if errors.As(err, &ae) {
		return ae.ErrorCode() == "NoSuchKey"
	}
	var re *azcore.ResponseError
	if errors.As(err, &re) {
		return re.ErrorCode == string(bloberror.BlobNotFound)
	}
	return false
}

// bucketErr wraps a NotFound-coded error that is not an absent object.
func bucketErr(err error) error {
	return fmt.Errorf("backup: bucket not reachable (missing, forbidden, in another region, or wrong credentials): %w", err)
}

// getJSON reads the object at key, decodes it as JSON into a T and returns
// it with the object's version. what names the object in errors.
func getJSON[T any](ctx context.Context, st Store, key, what string) (T, string, error) {
	var v T
	rc, version, err := st.GetVersioned(ctx, key)
	if err != nil {
		return v, "", err
	}
	defer rc.Close()
	b, err := io.ReadAll(rc)
	if err != nil {
		return v, "", fmt.Errorf("read %s: %w", what, err)
	}
	if err := json.Unmarshal(b, &v); err != nil {
		var zero T
		return zero, "", fmt.Errorf("decode %s: %w", what, err)
	}
	return v, version, nil
}

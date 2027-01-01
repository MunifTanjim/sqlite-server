package backup

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// nodeUsageIdle is how long after its last use a node's downloaded meta
// database is removed; nodeUsageSweepInterval is how often that is checked.
var (
	nodeUsageIdle          = 10 * time.Minute
	nodeUsageSweepInterval = time.Minute
)

// ErrNodeUsageClosed is returned by NodeUsageCache.Usage after Close.
var ErrNodeUsageClosed = errors.New("backup: node usage cache closed")

// NodeUsageCache reads usage rows from other nodes' meta backups, for a
// forced adopt. It keeps one downloaded copy per node and downloads it again
// only when the object's version changes.
//
// Each Usage call checks the version with one GetVersioned call and reads the
// body only when the version changed; an unchanged version closes the body
// unread. Object stores stream the body, so an unread one costs a request but
// not the transfer. The file:// store reads the whole file to compute its
// version, which is local.
type NodeUsageCache struct {
	st      Store
	tempDir string
	idle    time.Duration

	mu     sync.Mutex
	dir    string // created on first download, under tempDir
	nodes  map[string]*nodeMeta
	closed bool

	stop chan struct{}
	done chan struct{}
}

// nodeMeta is the downloaded meta database of one node. sem is held by the
// one call working on it: a refresh and query, an eviction, or Close.
type nodeMeta struct {
	sem      chan struct{}
	dead     bool // evicted or closed; callers must look the node up again
	path     string
	version  string
	db       *meta.Store // nil before the first download or with no backup
	lastUsed time.Time
}

// NewNodeUsageCache returns a cache that downloads into a directory it
// creates under tempDir. Close stops it and removes the directory.
func NewNodeUsageCache(st Store, tempDir string) *NodeUsageCache {
	c := &NodeUsageCache{
		st: st, tempDir: tempDir, idle: nodeUsageIdle,
		nodes: map[string]*nodeMeta{},
		stop:  make(chan struct{}), done: make(chan struct{}),
	}
	go c.evictLoop(nodeUsageSweepInterval)
	return c
}

// Usage returns the usage rows of database dbID, all months, from the meta
// backup of node nodeID. A missing backup returns no rows and no error.
// Concurrent calls for one node share a download.
func (c *NodeUsageCache) Usage(ctx context.Context, nodeID, dbID string) ([]meta.Usage, error) {
	for {
		e, err := c.entry(nodeID)
		if err != nil {
			return nil, err
		}
		select {
		case e.sem <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if e.dead {
			<-e.sem
			continue
		}
		rows, err := c.usageHeld(ctx, e, nodeID, dbID)
		e.lastUsed = time.Now()
		<-e.sem
		return rows, err
	}
}

// entry returns the entry of nodeID, creating it when absent.
func (c *NodeUsageCache) entry(nodeID string) (*nodeMeta, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, ErrNodeUsageClosed
	}
	e := c.nodes[nodeID]
	if e == nil {
		e = &nodeMeta{sem: make(chan struct{}, 1)}
		c.nodes[nodeID] = e
	}
	return e, nil
}

// usageHeld refreshes e if the backup changed and queries it. The caller
// holds e.sem.
func (c *NodeUsageCache) usageHeld(ctx context.Context, e *nodeMeta, nodeID, dbID string) ([]meta.Usage, error) {
	rc, version, err := c.st.GetVersioned(ctx, MetaKey(nodeID))
	if errors.Is(err, ErrNotExist) {
		return nil, e.drop()
	}
	if err != nil {
		return nil, fmt.Errorf("backup: read meta backup of node %s: %w", nodeID, err)
	}
	if e.db == nil || version != e.version {
		err = c.download(e, nodeID, rc, version)
	}
	rc.Close()
	if err != nil {
		return nil, err
	}
	rows, err := e.db.ListUsageRows(ctx, dbID)
	if err != nil {
		return nil, fmt.Errorf("backup: read usage from meta backup of node %s: %w", nodeID, err)
	}
	return rows, nil
}

// download replaces e's copy with the body of rc, at version.
func (c *NodeUsageCache) download(e *nodeMeta, nodeID string, rc io.Reader, version string) error {
	if e.path == "" {
		dir, err := c.cacheDir()
		if err != nil {
			return err
		}
		// Node ids are restricted by config; hex keeps any id a plain name.
		e.path = filepath.Join(dir, hex.EncodeToString([]byte(nodeID))+".db")
	}
	tmp := e.path + ".download"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = io.Copy(f, rc)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(tmp)
		return fmt.Errorf("backup: download meta backup of node %s: %w", nodeID, err)
	}
	if err := e.drop(); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, e.path); err != nil {
		os.Remove(tmp)
		return err
	}
	db, err := meta.OpenReadOnly(e.path)
	if err != nil {
		os.Remove(e.path)
		return fmt.Errorf("backup: open meta backup of node %s: %w", nodeID, err)
	}
	e.db, e.version = db, version
	return nil
}

// drop closes and removes e's copy, if any.
func (e *nodeMeta) drop() error {
	var err error
	if e.db != nil {
		err = e.db.Close()
		e.db = nil
	}
	e.version = ""
	if e.path != "" {
		if rerr := os.Remove(e.path); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
			err = errors.Join(err, rerr)
		}
	}
	return err
}

func (c *NodeUsageCache) cacheDir() (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.dir == "" {
		dir, err := os.MkdirTemp(c.tempDir, "nodeusage-")
		if err != nil {
			return "", fmt.Errorf("backup: create node usage directory: %w", err)
		}
		c.dir = dir
	}
	return c.dir, nil
}

func (c *NodeUsageCache) evictLoop(interval time.Duration) {
	defer close(c.done)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-c.stop:
			return
		case <-t.C:
			c.evictIdle()
		}
	}
}

// evictIdle removes the copies of nodes unused for c.idle. A node in use is
// skipped until the next round.
func (c *NodeUsageCache) evictIdle() {
	c.mu.Lock()
	entries := make(map[string]*nodeMeta, len(c.nodes))
	for id, e := range c.nodes {
		entries[id] = e
	}
	c.mu.Unlock()
	for id, e := range entries {
		select {
		case e.sem <- struct{}{}:
		default:
			continue
		}
		if !e.dead && time.Since(e.lastUsed) >= c.idle {
			c.mu.Lock()
			if c.nodes[id] == e {
				delete(c.nodes, id)
			}
			c.mu.Unlock()
			e.dead = true
			e.drop()
		}
		<-e.sem
	}
}

// Close stops eviction, waits for calls in progress, and removes every
// downloaded copy and the cache's directory. Later Usage calls fail with
// ErrNodeUsageClosed.
func (c *NodeUsageCache) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	entries := c.nodes
	c.nodes = nil
	c.mu.Unlock()
	close(c.stop)
	<-c.done
	var err error
	for _, e := range entries {
		e.sem <- struct{}{}
		e.dead = true
		err = errors.Join(err, e.drop())
		<-e.sem
	}
	// Read after the calls in progress ended: one of them may have created it.
	c.mu.Lock()
	dir := c.dir
	c.mu.Unlock()
	if dir != "" {
		err = errors.Join(err, os.RemoveAll(dir))
	}
	return err
}

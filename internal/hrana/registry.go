package hrana

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"time"
)

const (
	defaultIdleTimeout                      = 15 * time.Second
	defaultMaxStreamsPerDB                  = 128
	defaultMaxStreams                       = 10000
	defaultMaxStreamsPerTenant              = 1000
	defaultMaxTxnAge                        = 30 * time.Second
	defaultMaxStreamAge                     = time.Hour
	defaultMaxStoredSQLBytesPerTenant int64 = 256 << 20
	defaultMaxStoredSQLBytesTotal     int64 = 1 << 30
	streamIDLen                             = 16
	macLen                                  = 16
	batonLen                                = streamIDLen + 8 + macLen
)

var (
	ErrStreamNotFound = errors.New("stream not found")
	ErrStreamBusy     = errors.New("stream is in use")
	ErrTooManyStreams = errors.New("too many open streams")
)

type RegistryOptions struct {
	Secret      []byte
	IdleTimeout time.Duration // default 15s
	// MaxStreamsPerDB caps the open streams of one database (default 128).
	MaxStreamsPerDB int
	// MaxStreams caps the open streams of all databases (default 10000).
	MaxStreams int
	// MaxStreamsPerTenant caps the open streams of one tenant (default 1000).
	MaxStreamsPerTenant int
	// MaxTxnAge bounds how long a stream may sit between requests with a
	// transaction open (default 30s).
	MaxTxnAge time.Duration
	// MaxStreamAge bounds the lifetime of a stream (default 1h).
	MaxStreamAge time.Duration
	// MaxStoredSQLBytesPerTenant caps the store_sql bytes held by all streams
	// of one tenant (default 256 MiB).
	MaxStoredSQLBytesPerTenant int64
	// MaxStoredSQLBytes caps the store_sql bytes held by all streams (default
	// 1 GiB).
	MaxStoredSQLBytes int64

	noJanitor bool // tests: no background expiry
}

type entry struct {
	id       [streamIDLen]byte
	dbID     string
	tenant   string
	stream   *Stream
	release  func()
	seq      uint64
	taken    bool
	doomed   bool // closed by CloseDB/Close while taken: End closes it
	lastUsed time.Time
	created  time.Time
	txnSince time.Time // first End that left the current transaction open
}

// Registry tracks streams that outlive a single HTTP request.
type Registry struct {
	opts      RegistryOptions
	mu        sync.Mutex
	streams   map[[streamIDLen]byte]*entry
	perDB     map[string]int
	perTenant map[string]int
	closed    bool
	stop      chan struct{}
	done      chan struct{}

	sqlMu           sync.Mutex
	storedSQL       int64
	storedSQLTenant map[string]int64
}

// minSecretLen is the minimum HMAC key length.
const minSecretLen = 32

var ErrWeakSecret = errors.New("registry secret must be at least 32 bytes")

func NewRegistry(o RegistryOptions) (*Registry, error) {
	if len(o.Secret) < minSecretLen {
		return nil, ErrWeakSecret
	}
	if o.IdleTimeout <= 0 {
		o.IdleTimeout = defaultIdleTimeout
	}
	if o.MaxStreamsPerDB <= 0 {
		o.MaxStreamsPerDB = defaultMaxStreamsPerDB
	}
	if o.MaxStreams <= 0 {
		o.MaxStreams = defaultMaxStreams
	}
	if o.MaxStreamsPerTenant <= 0 {
		o.MaxStreamsPerTenant = defaultMaxStreamsPerTenant
	}
	if o.MaxTxnAge <= 0 {
		o.MaxTxnAge = defaultMaxTxnAge
	}
	if o.MaxStreamAge <= 0 {
		o.MaxStreamAge = defaultMaxStreamAge
	}
	if o.MaxStoredSQLBytesPerTenant <= 0 {
		o.MaxStoredSQLBytesPerTenant = defaultMaxStoredSQLBytesPerTenant
	}
	if o.MaxStoredSQLBytes <= 0 {
		o.MaxStoredSQLBytes = defaultMaxStoredSQLBytesTotal
	}
	r := &Registry{
		opts:            o,
		streams:         map[[streamIDLen]byte]*entry{},
		perDB:           map[string]int{},
		perTenant:       map[string]int{},
		storedSQLTenant: map[string]int64{},
		stop:            make(chan struct{}),
		done:            make(chan struct{}),
	}
	if o.noJanitor {
		close(r.done)
	} else {
		go r.janitor()
	}
	return r, nil
}

func (r *Registry) janitor() {
	defer close(r.done)
	interval := min(r.opts.IdleTimeout, r.opts.MaxTxnAge, r.opts.MaxStreamAge) / 4
	if interval < time.Millisecond {
		interval = time.Millisecond
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-r.stop:
			return
		case <-t.C:
			r.expire()
		}
	}
}

func (r *Registry) expire() {
	now := time.Now()
	var victims []*entry
	r.mu.Lock()
	for id, e := range r.streams {
		if !e.taken && (now.Sub(e.lastUsed) > r.opts.IdleTimeout || r.agedLocked(e, now)) {
			r.removeLocked(id)
			victims = append(victims, e)
		}
	}
	r.mu.Unlock()
	closeEntries(victims)
}

// agedLocked reports whether e has held a transaction across requests for
// longer than MaxTxnAge or has existed for longer than MaxStreamAge.
func (r *Registry) agedLocked(e *entry, now time.Time) bool {
	return (!e.txnSince.IsZero() && now.Sub(e.txnSince) > r.opts.MaxTxnAge) ||
		now.Sub(e.created) > r.opts.MaxStreamAge
}

func closeEntries(es []*entry) {
	for _, e := range es {
		e.stream.Close()
		e.release()
	}
}

func (r *Registry) mac(dbID string, id [streamIDLen]byte, seq uint64) []byte {
	h := hmac.New(sha256.New, r.opts.Secret)
	var seqb [8]byte
	binary.BigEndian.PutUint64(seqb[:], seq)
	// Length-prefix dbID so (dbID, streamID) boundaries are unambiguous.
	h.Write([]byte{byte(len(dbID) >> 8), byte(len(dbID))})
	h.Write([]byte(dbID))
	h.Write(id[:])
	h.Write(seqb[:])
	return h.Sum(nil)[:macLen]
}

func (r *Registry) baton(e *entry) string {
	b := make([]byte, 0, batonLen)
	b = append(b, e.id[:]...)
	b = binary.BigEndian.AppendUint64(b, e.seq)
	b = append(b, r.mac(e.dbID, e.id, e.seq)...)
	return base64.RawURLEncoding.EncodeToString(b)
}

// Lease is exclusive use of a stream. Call End exactly once.
type Lease struct {
	r       *Registry
	e       *entry
	rotated *string
}

// Rotate issues the baton the client will use next while the lease is still
// held. The stream stays taken until End; End(true) then returns this baton.
func (l *Lease) Rotate() string {
	if l.rotated != nil {
		return *l.rotated
	}
	l.r.mu.Lock()
	l.e.seq++
	b := l.r.baton(l.e)
	l.r.mu.Unlock()
	l.rotated = &b
	return b
}

func (l *Lease) Stream() *Stream { return l.e.stream }

// removeLocked unregisters a stream. r.mu must be held.
func (r *Registry) removeLocked(id [streamIDLen]byte) {
	e, ok := r.streams[id]
	if !ok {
		return
	}
	delete(r.streams, id)
	if r.perDB[e.dbID]--; r.perDB[e.dbID] <= 0 {
		delete(r.perDB, e.dbID)
	}
	if r.perTenant[e.tenant]--; r.perTenant[e.tenant] <= 0 {
		delete(r.perTenant, e.tenant)
	}
}

// Begin registers a new stream of database dbID, owned by tenant, and returns
// a lease on it. release is called exactly once, when the stream is closed.
// If the stream limits are reached, Begin closes s, calls release and returns
// ErrTooManyStreams.
func (r *Registry) Begin(dbID, tenant string, s *Stream, release func()) (*Lease, error) {
	if release == nil {
		release = func() {}
	}
	now := time.Now()
	e := &entry{dbID: dbID, tenant: tenant, stream: s, release: release, taken: true, lastUsed: now, created: now}
	if _, err := rand.Read(e.id[:]); err != nil {
		panic(err)
	}
	s.sqlBudget = &tenantSQLBudget{r: r, tenant: tenant}
	r.mu.Lock()
	switch {
	case r.closed:
		e.doomed = true
	case len(r.streams) >= r.opts.MaxStreams || r.perDB[dbID] >= r.opts.MaxStreamsPerDB ||
		r.perTenant[tenant] >= r.opts.MaxStreamsPerTenant:
		r.mu.Unlock()
		closeEntries([]*entry{e})
		return nil, ErrTooManyStreams
	default:
		r.streams[e.id] = e
		r.perDB[dbID]++
		r.perTenant[tenant]++
	}
	r.mu.Unlock()
	return &Lease{r: r, e: e}, nil
}

// Take leases the stream identified by baton. Only the latest baton of a
// stream is accepted.
func (r *Registry) Take(dbID, baton string) (*Lease, error) {
	raw, err := base64.RawURLEncoding.Strict().DecodeString(baton)
	if err != nil || len(raw) != batonLen {
		return nil, ErrStreamNotFound
	}
	var id [streamIDLen]byte
	copy(id[:], raw[:streamIDLen])
	seq := binary.BigEndian.Uint64(raw[streamIDLen : streamIDLen+8])
	if !hmac.Equal(raw[streamIDLen+8:], r.mac(dbID, id, seq)) {
		return nil, ErrStreamNotFound
	}
	r.mu.Lock()
	e, ok := r.streams[id]
	if !ok || e.dbID != dbID || e.seq != seq || e.doomed {
		r.mu.Unlock()
		return nil, ErrStreamNotFound
	}
	if e.taken {
		r.mu.Unlock()
		return nil, ErrStreamBusy
	}
	if r.agedLocked(e, time.Now()) {
		r.removeLocked(id)
		r.mu.Unlock()
		closeEntries([]*entry{e})
		return nil, ErrStreamNotFound
	}
	e.taken = true
	r.mu.Unlock()
	return &Lease{r: r, e: e}, nil
}

// End gives up the lease. keep=false closes the stream and returns nil.
// keep=true retains the stream and returns a fresh baton, unless the stream
// was closed meanwhile by CloseDB or Registry.Close or is past its maximum
// age, in which case it is closed here and nil is returned.
func (l *Lease) End(keep bool) *string {
	r, e := l.r, l.e
	inTxn := keep && e.stream.InTransaction()
	r.mu.Lock()
	now := time.Now()
	if !inTxn {
		e.txnSince = time.Time{}
	} else if e.txnSince.IsZero() {
		e.txnSince = now
	}
	if keep && !e.doomed && !r.closed && !r.agedLocked(e, now) {
		if l.rotated == nil {
			e.seq++
		}
		e.taken = false
		e.lastUsed = now
		b := r.baton(e)
		r.mu.Unlock()
		return &b
	}
	r.removeLocked(e.id)
	r.mu.Unlock()
	closeEntries([]*entry{e})
	return nil
}

// Return gives the lease back without rotating the baton, so the stream's
// owner can keep using its current baton. A stream doomed meanwhile is closed.
func (l *Lease) Return() {
	r, e := l.r, l.e
	r.mu.Lock()
	if !e.doomed && !r.closed {
		e.taken = false
		r.mu.Unlock()
		return
	}
	r.removeLocked(e.id)
	r.mu.Unlock()
	closeEntries([]*entry{e})
}

// CloseDB closes all streams of a database. Streams currently leased are
// closed when their lease ends.
func (r *Registry) CloseDB(dbID string) {
	var victims []*entry
	r.mu.Lock()
	for id, e := range r.streams {
		if e.dbID != dbID {
			continue
		}
		if e.taken {
			e.doomed = true
			continue
		}
		r.removeLocked(id)
		victims = append(victims, e)
	}
	r.mu.Unlock()
	closeEntries(victims)
}

// Close stops the janitor and closes all idle streams. Leased streams are
// closed when their lease ends (End then returns nil). Idempotent.
func (r *Registry) Close() {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.closed = true
	close(r.stop)
	var victims []*entry
	for id, e := range r.streams {
		if e.taken {
			e.doomed = true
			continue
		}
		r.removeLocked(id)
		victims = append(victims, e)
	}
	r.mu.Unlock()
	<-r.done
	closeEntries(victims)
}

// tenantSQLBudget charges a stream's stored SQL to its tenant's and the
// server's budgets.
type tenantSQLBudget struct {
	r      *Registry
	tenant string
}

func (b *tenantSQLBudget) reserve(n int) *Error {
	r := b.r
	r.sqlMu.Lock()
	defer r.sqlMu.Unlock()
	if int64(n) > r.opts.MaxStoredSQLBytesPerTenant-r.storedSQLTenant[b.tenant] {
		return storedSQLLimit(fmt.Sprintf("at most %d bytes per tenant", r.opts.MaxStoredSQLBytesPerTenant))
	}
	if int64(n) > r.opts.MaxStoredSQLBytes-r.storedSQL {
		return storedSQLLimit(fmt.Sprintf("at most %d bytes on this server", r.opts.MaxStoredSQLBytes))
	}
	r.storedSQLTenant[b.tenant] += int64(n)
	r.storedSQL += int64(n)
	return nil
}

func (b *tenantSQLBudget) release(n int) {
	r := b.r
	r.sqlMu.Lock()
	defer r.sqlMu.Unlock()
	r.storedSQL -= int64(n)
	if r.storedSQLTenant[b.tenant] -= int64(n); r.storedSQLTenant[b.tenant] <= 0 {
		delete(r.storedSQLTenant, b.tenant)
	}
}

// storedSQLUsage returns the stored SQL bytes of all streams and of tenant.
func (r *Registry) storedSQLUsage(tenant string) (total, ofTenant int64) {
	r.sqlMu.Lock()
	defer r.sqlMu.Unlock()
	return r.storedSQL, r.storedSQLTenant[tenant]
}

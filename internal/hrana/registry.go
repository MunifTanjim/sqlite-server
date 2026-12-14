package hrana

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"sync"
	"time"
)

const (
	defaultIdleTimeout = 15 * time.Second
	streamIDLen        = 16
	macLen             = 16
	batonLen           = streamIDLen + 8 + macLen
)

var (
	ErrStreamNotFound = errors.New("stream not found")
	ErrStreamBusy     = errors.New("stream is in use")
)

type RegistryOptions struct {
	Secret      []byte
	IdleTimeout time.Duration // default 15s
}

type entry struct {
	id       [streamIDLen]byte
	dbID     string
	stream   *Stream
	release  func()
	seq      uint64
	taken    bool
	doomed   bool // closed by CloseDB/Close while taken: End closes it
	lastUsed time.Time
}

// Registry tracks streams that outlive a single HTTP request.
type Registry struct {
	opts    RegistryOptions
	mu      sync.Mutex
	streams map[[streamIDLen]byte]*entry
	closed  bool
	stop    chan struct{}
	done    chan struct{}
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
	r := &Registry{
		opts:    o,
		streams: map[[streamIDLen]byte]*entry{},
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
	}
	go r.janitor()
	return r, nil
}

func (r *Registry) janitor() {
	defer close(r.done)
	interval := r.opts.IdleTimeout / 4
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
		if !e.taken && now.Sub(e.lastUsed) > r.opts.IdleTimeout {
			delete(r.streams, id)
			victims = append(victims, e)
		}
	}
	r.mu.Unlock()
	closeEntries(victims)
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

// Begin registers a new stream and returns a lease on it. release is called
// exactly once, when the stream is closed.
func (r *Registry) Begin(dbID string, s *Stream, release func()) *Lease {
	if release == nil {
		release = func() {}
	}
	e := &entry{dbID: dbID, stream: s, release: release, taken: true, lastUsed: time.Now()}
	if _, err := rand.Read(e.id[:]); err != nil {
		panic(err)
	}
	r.mu.Lock()
	if r.closed {
		e.doomed = true
	} else {
		r.streams[e.id] = e
	}
	r.mu.Unlock()
	return &Lease{r: r, e: e}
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
	defer r.mu.Unlock()
	e, ok := r.streams[id]
	if !ok || e.dbID != dbID || e.seq != seq || e.doomed {
		return nil, ErrStreamNotFound
	}
	if e.taken {
		return nil, ErrStreamBusy
	}
	e.taken = true
	return &Lease{r: r, e: e}, nil
}

// End gives up the lease. keep=false closes the stream and returns nil.
// keep=true retains the stream and returns a fresh baton, unless the stream
// was closed meanwhile by CloseDB or Registry.Close, in which case it is
// closed here and nil is returned.
func (l *Lease) End(keep bool) *string {
	r, e := l.r, l.e
	r.mu.Lock()
	if keep && !e.doomed && !r.closed {
		if l.rotated == nil {
			e.seq++
		}
		e.taken = false
		e.lastUsed = time.Now()
		b := r.baton(e)
		r.mu.Unlock()
		return &b
	}
	delete(r.streams, e.id)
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
	delete(r.streams, e.id)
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
		delete(r.streams, id)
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
		delete(r.streams, id)
		victims = append(victims, e)
	}
	r.mu.Unlock()
	<-r.done
	closeEntries(victims)
}

// Package server wires the client and admin listeners together.
package server

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/admin"
	"github.com/MunifTanjim/sqlite-server/internal/auth"
	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/config"
	"github.com/MunifTanjim/sqlite-server/internal/dbmanager"
	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/engine/capi"
	"github.com/MunifTanjim/sqlite-server/internal/hrana"
	"github.com/MunifTanjim/sqlite-server/internal/httperr"
	"github.com/MunifTanjim/sqlite-server/internal/memtrim"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
	"github.com/MunifTanjim/sqlite-server/internal/metering"
	"github.com/MunifTanjim/sqlite-server/internal/metrics"
	"github.com/MunifTanjim/sqlite-server/internal/tier"
	"github.com/MunifTanjim/sqlite-server/internal/version"
)

var _ hrana.Meter = (*metering.Meter)(nil)

const pageSize = 4096

type Server struct {
	cfg      config.Config
	store    *meta.Store
	manager  *dbmanager.Manager
	registry *hrana.Registry
	verifier *auth.Verifier
	hrana    http.Handler
	metrics  *metrics.Metrics
	client   *http.Server
	admin    *http.Server
	limiter  *dbLimiter
	tenants  *dbLimiter
	slotWait time.Duration
	meter    *metering.Meter
	sampler  *metering.Sampler
	trimmer  *memtrim.Trimmer
	// backups and backupStore are nil when backups are disabled.
	backups     *backup.Service
	backupStore backup.Store
	metaBackup  *backup.MetaBackup
	// nodeUsage reads other nodes' meta backups for forced adopts; nil
	// when backups are disabled.
	nodeUsage *backup.NodeUsageCache
	// tier offloads idle databases and records last use; offload is off
	// when backups are.
	tier *tier.Tierer

	sinkCloser io.Closer
	bgCancel   context.CancelFunc
	bg         sync.WaitGroup
	closeOnce  sync.Once
	closeErr   error
	// unlockDataDir releases the data directory lock; closeResources calls it
	// last.
	unlockDataDir func() error
	// shutdownDeadline, set when Serve begins shutting down, is the deadline
	// for the shutdown. The HTTP drain gets at most half of it; the final
	// syncs and the usage flush share it. The backup-state flush, the final
	// meta upload, the usage commit to the meta store (metering's
	// commitTimeout, which ignores the deadline) and the clean-stop saves
	// have their own time limits, so shutdown can overrun it by up to
	// flushStatesTimeout plus finalMetaBackupTimeout plus the commit, plus
	// about backup's cleanSaveTimeout for each batch of databases closed
	// together (dbmanager closes closeConcurrency at a time). Unix
	// nanoseconds; 0 until set.
	shutdownDeadline atomic.Int64
	// ready is true from when Serve starts serving until shutdown begins.
	ready atomic.Bool

	countsMu sync.Mutex
	counts   meta.NodeCounts
	countsAt time.Time
}

// wrapBackupStore lets tests substitute the object store.
var wrapBackupStore = func(s backup.Store) backup.Store { return s }

const onCloseSampleTimeout = 5 * time.Second

// finalMetaBackupTimeout bounds the final meta backup upload. It does not
// share the shutdown deadline, which the final syncs can use up. A variable
// so tests can shorten it.
var finalMetaBackupTimeout = 10 * time.Second

// flushStatesTimeout bounds the wait for queued backup-state saves before the
// final meta backup, so a stuck meta writer cannot use up the upload's own
// time limit. A variable so tests can shorten it.
var flushStatesTimeout = 2 * time.Second

// storageFlushInterval is how often size samples taken on close are written.
const storageFlushInterval = 5 * time.Second

// offloadSweepInterval is how often idle databases are offloaded.
const offloadSweepInterval = 10 * time.Minute

// trimInterval is the most often freed engine memory is returned to the OS.
const trimInterval = 30 * time.Second

// New builds a server. It holds a lock on the data directory until
// closeResources, or until New fails.
func New(cfg config.Config) (*Server, error) {
	cfg = withDefaults(cfg)
	if cfg.BackupURL != "" && cfg.NodeID == "" {
		return nil, errors.New("server: node-id is required with backup-url")
	}
	if cfg.NodeID != "" && !config.ValidNodeID(cfg.NodeID) {
		return nil, fmt.Errorf("server: invalid node-id %q", cfg.NodeID)
	}
	// A missing key fails before anything is created in the data directory.
	key, err := loadKey(cfg.KeyFile)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.DataDir, 0o700); err != nil {
		return nil, fmt.Errorf("server: create %s: %w", cfg.DataDir, err)
	}
	unlock, err := lockDataDir(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	s, err := newLocked(cfg, key)
	if err != nil {
		unlock()
		return nil, err
	}
	s.unlockDataDir = unlock
	return s, nil
}

func newLocked(cfg config.Config, key ed25519.PrivateKey) (*Server, error) {
	for _, d := range []string{cfg.DataDir, filepath.Join(cfg.DataDir, "dbs")} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return nil, fmt.Errorf("server: create %s: %w", d, err)
		}
	}
	store, err := meta.Open(filepath.Join(cfg.DataDir, "meta.db"))
	if err != nil {
		return nil, fmt.Errorf("server: open meta store: %w", err)
	}
	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		store.Close()
		return nil, fmt.Errorf("server: generate baton secret: %w", err)
	}
	reg, err := hrana.NewRegistry(hrana.RegistryOptions{
		Secret:              secret,
		IdleTimeout:         cfg.StreamTimeout,
		MaxStreamsPerDB:     cfg.MaxStreamsPerDB,
		MaxStreamsPerTenant: cfg.MaxStreamsPerTenant,
		MaxStreams:          cfg.MaxStreams,
		MaxTxnAge:           cfg.MaxTxnAge,
		MaxStreamAge:        cfg.MaxStreamAge,

		MaxStoredSQLBytesPerTenant: cfg.MaxStoredSQLBytesPerTenant,
		MaxStoredSQLBytes:          cfg.MaxStoredSQLBytes,
	})
	if err != nil {
		store.Close()
		return nil, fmt.Errorf("server: create registry: %w", err)
	}
	if err := prepareEngineTempDir(cfg.EngineTempDir, cfg.Engine); err != nil {
		reg.Close()
		store.Close()
		return nil, err
	}
	eng, err := newEngine(cfg)
	if err != nil {
		reg.Close()
		store.Close()
		return nil, err
	}
	sink, sinkCloser, err := metering.ParseSink(cfg.UsageSink, cfg.UsageWebhookToken)
	if err != nil {
		reg.Close()
		store.Close()
		return nil, fmt.Errorf("server: --usage-sink: %w", err)
	}
	mx := metrics.New()
	var backups *backup.Service
	var backupStore backup.Store
	var metaBackup *backup.MetaBackup
	switch {
	case cfg.BackupURL == "":
	case cfg.Engine == string(capi.ProfileTurso):
		slog.Warn("backups are disabled with --engine turso")
	default:
		backupStore, err = backup.OpenStore(context.Background(), cfg.BackupURL, cfg.BackupUploadConcurrency)
		if err != nil {
			reg.Close()
			store.Close()
			return nil, fmt.Errorf("server: --backup-url: %w", err)
		}
		backupStore = wrapBackupStore(backupStore)
		backups = backup.NewService(backup.Options{
			Store:             backupStore,
			Meta:              store,
			Engine:            eng,
			DataDir:           cfg.DataDir,
			NodeID:            cfg.NodeID,
			SyncInterval:      cfg.BackupSyncInterval,
			SnapshotInterval:  cfg.BackupSnapshotInterval,
			Retention:         cfg.BackupRetention,
			OnSync:            mx.ObserveBackupSync,
			OnSnapshotFailure: mx.ObserveSnapshotFailure,
		})
		metaBackup = &backup.MetaBackup{
			Store:    backupStore,
			NodeID:   cfg.NodeID,
			Meta:     store,
			MetaPath: filepath.Join(cfg.DataDir, "meta.db"),
		}
	}
	if backups != nil {
		// A bucket without this node's marker while meta.db holds databases
		// created with ownership records is the wrong bucket, or one this
		// node cannot see: every ownership record would look absent.
		if err := backups.StartNodeMarker(context.Background()); err != nil {
			backups.Close()
			backupStore.Close()
			reg.Close()
			store.Close()
			return nil, fmt.Errorf("server: %w", err)
		}
		// Before anything can open a database or write to the bucket, and
		// apart from the file cleanup below, which may fail. Each database
		// stays fenced until its ownership is checked in this process.
		if err := backups.FenceAtStart(context.Background()); err != nil {
			backups.Close()
			backupStore.Close()
			reg.Close()
			store.Close()
			return nil, fmt.Errorf("server: %w", err)
		}
	}
	offloadAfter := cfg.OffloadAfter
	if backups == nil && offloadAfter > 0 {
		slog.Info("offload is disabled because backups are off")
		offloadAfter = 0
	}
	// The manager is built before the sampler and the tierer; its hooks read
	// s.sampler and tr, which are set below before any database can open.
	var s *Server
	var tr *tier.Tierer
	mopts := dbmanager.Options{
		IdleTimeout: cfg.IdleTimeout,
		MaxOpen:     cfg.MaxOpen,
		Prepare:     func(ctx context.Context, id string) error { return tr.Prepare(ctx, id) },
		// Client opens and closes; an offload's own do not count.
		OnUse: func(id string) { tr.Touch(id) },
		OnClose: func(id string) {
			s.sampleOnClose(id)
			s.trimmer.Notify()
		},
	}
	if backups != nil {
		mopts.OnOpen = backups.Start
		mopts.BeforeClose = func(id string, _ engine.DB) { backups.Stop(id) }
		mopts.CanIdleClose = backups.CaughtUp
	}
	mgr := dbmanager.New(eng, cfg.DataDir, mopts)
	tr = tier.New(tier.Options{
		Store:        store,
		Backups:      backups,
		Manager:      mgr,
		Registry:     reg,
		BucketStore:  backupStore,
		Engine:       eng,
		DataDir:      cfg.DataDir,
		OffloadAfter: offloadAfter,
		Concurrency:  cfg.OffloadConcurrency,
		NodeID:       cfg.NodeID,
		Metrics:      mx,

		RestoreConcurrency: cfg.RestoreDownloadConcurrency,
		// s is set before any offload can run.
		OpenOptions: func(d meta.Database) engine.OpenOptions { return s.openOptions(d) },
	})
	var nodeUsage *backup.NodeUsageCache
	if backups != nil {
		// A manifest write of a database not opened since the start checks
		// its ownership first.
		backups.SetOwnerCheck(tr.CheckOwner)
		nodeUsage = backup.NewNodeUsageCache(backupStore, cfg.EngineTempDir)
	}
	// Files left by a crashed offload or restore. A failure is logged: the
	// files of an offloaded row are never opened, and the next start retries.
	if err := tr.CleanLeftovers(context.Background()); err != nil {
		slog.Error("server: clean offload and restore leftovers", "err", err)
	}
	// Tombstones for a gone ownership record whose record names this node
	// again, as after a start against the wrong bucket, are put back.
	tr.StartHealing()

	meter := metering.New(store, sink, metering.Options{FlushInterval: cfg.UsageFlushInterval})
	s = &Server{
		cfg:      cfg,
		trimmer:  memtrim.New(trimInterval),
		metrics:  mx,
		store:    store,
		manager:  mgr,
		registry: reg,
		verifier: &auth.Verifier{Key: key.Public().(ed25519.PublicKey), Store: store},
		hrana: hrana.NewHandler(reg, hrana.HandlerOptions{
			MaxRequestBytes:   cfg.MaxRequestBytes,
			MaxResponseBytes:  cfg.MaxResponseBytes,
			MaxStoredSQL:      cfg.MaxStoredSQLPerStream,
			MaxStoredSQLBytes: cfg.MaxStoredSQLBytesPerStream,
			WriteTimeout:      2 * cfg.StreamTimeout,
			StatementTimeout:  cfg.StatementTimeout,
			RequestTimeout:    cfg.RequestTimeout,
			OnQuotaRejected:   mx.RejectQuota,
			MaxUnsynced:       cfg.MaxUnsynced,
			OnBackupRefused:   mx.RefuseBackupWrite,
		}),
		limiter:  newDBLimiter(cfg.MaxConcurrentPerDB),
		tenants:  newDBLimiter(cfg.MaxConcurrentPerTenant),
		slotWait: defaultSlotWait,
		meter:    meter,
		sampler: &metering.Sampler{
			Store:    store,
			Meter:    meter,
			DataDir:  cfg.DataDir,
			Interval: cfg.StorageSampleInterval,
		},
		sinkCloser:  sinkCloser,
		backups:     backups,
		backupStore: backupStore,
		metaBackup:  metaBackup,
		nodeUsage:   nodeUsage,
		tier:        tr,
	}
	s.registerComponentMetrics()
	adminH := admin.NewHandler(admin.Deps{
		Store:    store,
		Issuer:   &auth.Issuer{Key: key, Store: store},
		Manager:  mgr,
		Registry: reg,
		Meter:    s.meter,
		Metrics:  s.metrics.Handler(),

		MaxDBSize:        cfg.MaxDBSize,
		DataDir:          cfg.DataDir,
		TempDir:          cfg.EngineTempDir,
		NodeCounts:       s.nodeCounts,
		Backups:          backups,
		NodeID:           cfg.NodeID,
		Tier:             tr,
		NodeUsage:        nodeUsage,
		BackupRetention:  cfg.BackupRetention,
		DeletedRetention: cfg.DeletedRetention,
	}, cfg.AdminToken)
	// ReadTimeout covers the request body. Responses get per-write deadlines
	// in the hrana handler instead of a WriteTimeout, which would cut off
	// long cursor streams.
	s.client = &http.Server{
		Addr:              cfg.Listen,
		Handler:           s.ClientHandler(),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       cfg.ReadTimeout,
		IdleTimeout:       cfg.HTTPIdleTimeout,
	}
	s.admin = &http.Server{Addr: cfg.AdminListen, Handler: s.instrumentAdmin(adminH), ReadHeaderTimeout: 10 * time.Second}
	return s, nil
}

// registerComponentMetrics exports the counters of the database manager,
// the meter and, when backups are enabled, the backup service.
func (s *Server) registerComponentMetrics() {
	m := s.metrics
	mgr := s.manager.Counters
	m.GaugeFunc("sqlite_server_databases_open", "Databases open or opening.",
		func() float64 { return float64(s.manager.OpenCount()) })
	m.CounterFunc("sqlite_server_database_opens_total", "Databases opened.",
		func() float64 { return float64(mgr().Opens) })
	m.CounterFunc("sqlite_server_database_closes_total", "Databases closed: idle, evicted, removed or at shutdown.",
		func() float64 { return float64(mgr().Closes) })
	m.CounterFunc("sqlite_server_database_evictions_total", "Databases closed to stay within --max-open.",
		func() float64 { return float64(mgr().Evictions) })
	m.GaugeFunc("sqlite_server_connections_idle", "Pooled idle connections of open databases.",
		func() float64 { return float64(mgr().IdleConns) })
	m.CounterFunc("sqlite_server_connections_opened_total", "Engine connections opened for client requests.",
		func() float64 { return float64(mgr().ConnsOpened) })
	meter := s.meter.Stats
	m.CounterFunc("sqlite_server_usage_flushes_total", "Usage flushes.",
		func() float64 { return float64(meter().Flushes) })
	m.CounterFunc("sqlite_server_usage_flush_failures_total", "Usage flushes whose commit to the metadata store failed.",
		func() float64 { return float64(meter().FlushFailures) })
	m.CounterFunc("sqlite_server_usage_publish_failures_total", "Usage publishes to the sink that failed.",
		func() float64 { return float64(meter().PublishFailures) })
	if s.backups == nil {
		return
	}
	m.RegisterBackups()
	s.registerTieringMetrics()
	m.GaugeFunc("sqlite_server_backup_states_queued", "Backup-state saves waiting for the metadata writer.",
		func() float64 { return float64(s.store.QueuedBackupStates()) })
	m.GaugeFunc("sqlite_server_backup_manifests_pending", "Manifests the last sweep left pending.",
		func() float64 { return float64(s.backups.PendingManifests()) })
	m.GaugeFunc("sqlite_server_meta_backup_last_success_timestamp_seconds", "Unix time of the last meta database upload; 0 before the first.",
		func() float64 {
			t := s.metaBackup.LastSuccess()
			if t.IsZero() {
				return 0
			}
			return float64(t.UnixNano()) / 1e9
		})
}

// ownedCountTTL is how long the owned and offloaded counts are reused. A
// variable so tests can disable the cache.
var ownedCountTTL = 10 * time.Second

// nodeCounts returns the database counts by ownership, reused for up to
// ownedCountTTL. A failed count returns the previous one.
func (s *Server) nodeCounts() meta.NodeCounts {
	s.countsMu.Lock()
	defer s.countsMu.Unlock()
	if !s.countsAt.IsZero() && time.Since(s.countsAt) < ownedCountTTL {
		return s.counts
	}
	c, err := s.store.CountNodeDatabases(context.Background())
	if err != nil {
		slog.Warn("server: count databases", "err", err)
		return s.counts
	}
	s.counts, s.countsAt = c, time.Now()
	return c
}

// registerTieringMetrics exports the tiering counters and the backup lag.
// It is called only when backups are enabled.
func (s *Server) registerTieringMetrics() {
	m := s.metrics
	stats := s.tier.Stats
	m.CounterFunc("sqlite_server_offloads_total", "Databases offloaded to the bucket.",
		func() float64 { return float64(stats().Offloads) })
	m.CounterFunc("sqlite_server_offload_failures_total", "Offloads that started and failed; the database stays local.",
		func() float64 { return float64(stats().OffloadFailures) })
	m.CounterFunc("sqlite_server_cold_starts_total", "Offloaded databases restored on a request.",
		func() float64 { return float64(stats().ColdStarts) })
	m.CounterFunc("sqlite_server_cold_start_failures_total", "Cold starts whose restore ran and failed.",
		func() float64 { return float64(stats().ColdStartFailures) })
	m.CounterFunc("sqlite_server_cold_start_refusals_total", "Cold starts refused because the database was busy or deleted; not failures.",
		func() float64 { return float64(stats().ColdStartRefusals) })

	m.GaugeFunc("sqlite_server_databases_owned", "Live databases this node owns, active or offloaded; cached for up to 10s.",
		func() float64 { return float64(s.nodeCounts().Owned) })
	m.GaugeFunc("sqlite_server_databases_offloaded", "Live databases offloaded to the bucket; cached for up to 10s.",
		func() float64 { return float64(s.nodeCounts().Offloaded) })
	m.GaugeFunc("sqlite_server_oldest_unsynced_write_age_seconds", "Largest age of unshipped WAL frames over open databases.",
		func() float64 { return s.backups.OldestUnsyncedAge(s.manager.OpenIDs()).Seconds() })
}

// prepareEngineTempDir checks that dir is a writable directory and points the
// engine at it. SQLite reads SQLITE_TMPDIR once, at the first open, so this
// must run before the engine library is loaded. The turso library ignores
// SQLITE_TMPDIR and uses TMPDIR.
func prepareEngineTempDir(dir, engine string) error {
	if dir == "" {
		return nil
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return fmt.Errorf("server: --engine-temp-dir %s: %w", dir, err)
	}
	dir = abs
	fi, err := os.Stat(dir)
	if err == nil && !fi.IsDir() {
		err = fmt.Errorf("not a directory")
	}
	if err != nil {
		return fmt.Errorf("server: --engine-temp-dir %s: %w", dir, err)
	}
	f, err := os.CreateTemp(dir, ".probe-*")
	if err != nil {
		return fmt.Errorf("server: --engine-temp-dir %s: %w", dir, err)
	}
	f.Close()
	os.Remove(f.Name())
	vars := []string{"SQLITE_TMPDIR"}
	if engine == "turso" {
		vars = append(vars, "TMPDIR")
	}
	for _, v := range vars {
		if err := os.Setenv(v, dir); err != nil {
			return fmt.Errorf("server: --engine-temp-dir %s: %w", dir, err)
		}
	}
	return nil
}

func newEngine(cfg config.Config) (engine.Engine, error) {
	var p capi.Profile
	var hint string
	switch cfg.Engine {
	case "sqlite":
		p, hint = capi.ProfileSQLite, "make engine"
	case "turso":
		p, hint = capi.ProfileTurso, "ENGINE=turso make engine"
	default:
		return nil, fmt.Errorf("server: unknown engine %q (want sqlite or turso)", cfg.Engine)
	}
	lib, err := capi.Load(cfg.EngineLib, p)
	if err != nil {
		return nil, fmt.Errorf("server: load engine library %w (build it with %q)", err, hint)
	}
	slog.Info("engine library loaded", "profile", string(p), "path", cfg.EngineLib)
	if p == capi.ProfileTurso {
		slog.Warn("the turso engine profile is incomplete and not supported for production")
	}
	if cfg.EngineHeapLimit > 0 {
		if p == capi.ProfileTurso {
			slog.Warn("--engine-heap-limit is ignored with --engine turso")
		} else {
			lib.SetHardHeapLimit(cfg.EngineHeapLimit)
		}
	}
	return capi.New(lib), nil
}

// withDefaults fills limits left zero by callers that build Config directly.
func withDefaults(cfg config.Config) config.Config {
	if cfg.MaxConcurrentPerDB <= 0 {
		cfg.MaxConcurrentPerDB = config.DefaultMaxConcurrentPerDB
	}
	if cfg.MaxConcurrentPerTenant <= 0 {
		cfg.MaxConcurrentPerTenant = config.DefaultMaxConcurrentPerTenant
	}
	if cfg.MaxStreamsPerTenant <= 0 {
		cfg.MaxStreamsPerTenant = config.DefaultMaxStreamsPerTenant
	}
	if cfg.MaxStreamsPerDB <= 0 {
		cfg.MaxStreamsPerDB = config.DefaultMaxStreamsPerDB
	}
	if cfg.MaxStreams <= 0 {
		cfg.MaxStreams = config.DefaultMaxStreams
	}
	if cfg.MaxTxnAge <= 0 {
		cfg.MaxTxnAge = config.DefaultMaxTxnAge
	}
	if cfg.MaxStreamAge <= 0 {
		cfg.MaxStreamAge = config.DefaultMaxStreamAge
	}
	if cfg.MaxStoredSQLPerStream <= 0 {
		cfg.MaxStoredSQLPerStream = config.DefaultMaxStoredSQLPerStream
	}
	if cfg.MaxStoredSQLBytesPerStream <= 0 {
		cfg.MaxStoredSQLBytesPerStream = config.DefaultMaxStoredSQLBytesPerStream
	}
	if cfg.MaxStoredSQLBytesPerTenant <= 0 {
		cfg.MaxStoredSQLBytesPerTenant = config.DefaultMaxStoredSQLBytesPerTenant
	}
	if cfg.MaxStoredSQLBytes <= 0 {
		cfg.MaxStoredSQLBytes = config.DefaultMaxStoredSQLBytes
	}
	if cfg.ReadTimeout <= 0 {
		cfg.ReadTimeout = config.DefaultReadTimeout
	}
	if cfg.HTTPIdleTimeout <= 0 {
		cfg.HTTPIdleTimeout = config.DefaultHTTPIdleTimeout
	}
	if cfg.Engine == "" {
		cfg.Engine = config.DefaultEngine
	}
	if cfg.EngineLib == "" {
		cfg.EngineLib = capi.DefaultLibPath(capi.Profile(cfg.Engine))
	}
	if cfg.StatementTimeout <= 0 {
		cfg.StatementTimeout = config.DefaultStatementTimeout
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = config.DefaultRequestTimeout
	}
	if cfg.MaxValueBytes <= 0 {
		cfg.MaxValueBytes = config.DefaultMaxValueBytes
	}
	if cfg.MaxWALFactor <= 0 {
		cfg.MaxWALFactor = config.DefaultMaxWALFactor
	}
	if cfg.MaxDBSize <= 0 {
		cfg.MaxDBSize = config.DefaultMaxDBSize
	}
	if cfg.MinWALCapBytes <= 0 {
		cfg.MinWALCapBytes = config.DefaultMinWALCapBytes
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 15 * time.Second
	}
	if cfg.UsageSink == "" {
		cfg.UsageSink = config.DefaultUsageSink
	}
	if cfg.UsageFlushInterval <= 0 {
		cfg.UsageFlushInterval = config.DefaultUsageFlushInterval
	}
	if cfg.StorageSampleInterval <= 0 {
		cfg.StorageSampleInterval = config.DefaultStorageSampleInterval
	}
	if cfg.BackupSyncInterval <= 0 {
		cfg.BackupSyncInterval = config.DefaultBackupSyncInterval
	}
	if cfg.BackupSnapshotInterval <= 0 {
		cfg.BackupSnapshotInterval = config.DefaultBackupSnapshotInterval
	}
	if cfg.MaxUnsynced <= 0 {
		cfg.MaxUnsynced = config.DefaultMaxUnsynced
	}
	if cfg.KeyFile == "" {
		cfg.KeyFile = filepath.Join(cfg.DataDir, "token-key.pem")
	}
	if cfg.BackupRetention <= 0 {
		cfg.BackupRetention = config.DefaultBackupRetention
	}
	if cfg.DeletedRetention <= 0 {
		cfg.DeletedRetention = config.DefaultDeletedRetention
	}
	if cfg.OffloadConcurrency <= 0 {
		cfg.OffloadConcurrency = config.DefaultOffloadConcurrency
	}
	if cfg.ColdStartTimeout <= 0 {
		cfg.ColdStartTimeout = config.DefaultColdStartTimeout
	}
	if cfg.RestoreDownloadConcurrency <= 0 {
		cfg.RestoreDownloadConcurrency = config.DefaultRestoreDownloadConcurrency
	}
	return cfg
}

// loadKey reads the token signing key. The deployer creates it with
// `sqlite-server token-key`; the server never generates one.
func loadKey(path string) (ed25519.PrivateKey, error) {
	k, err := auth.LoadPrivateKey(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("server: token signing key %s not found: create one with `sqlite-server token-key --key-file %s` (the parent directory must exist)", path, path)
		}
		if errors.Is(err, fs.ErrPermission) {
			return nil, fmt.Errorf("server: token signing key %s is not readable by this user (expected mode 0640, owner root, group sqlite-server): %w", path, err)
		}
		return nil, fmt.Errorf("server: load token signing key %s: %w", path, err)
	}
	return k, nil
}

func (s *Server) ClientHandler() http.Handler {
	return s.instrumentClient(http.HandlerFunc(s.serveClient))
}
func (s *Server) AdminHandler() http.Handler { return s.admin.Handler }

func writeErr(w http.ResponseWriter, status int, msg string) { httperr.Write(w, status, msg) }

// writeNotOnNode answers a request for a database this node released.
func writeNotOnNode(w http.ResponseWriter) { httperr.NotOnNode(w) }

func bearerToken(r *http.Request) (string, bool) {
	scheme, tok, found := strings.Cut(r.Header.Get("Authorization"), " ")
	tok = strings.TrimSpace(tok)
	if !found || !strings.EqualFold(scheme, "Bearer") || tok == "" {
		return "", false
	}
	return tok, true
}

// Request classes for the HTTP metrics.
const (
	classPipeline = "pipeline"
	classCursor   = "cursor"
	classHealth   = "health"
	classAdmin    = "admin"
	classOther    = "other"
)

func (s *Server) instrumentClient(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sw := &statusWriter{ResponseWriter: w, class: classOther}
		defer s.observeRequest(sw, time.Now(), func() string { return sw.class })
		next.ServeHTTP(sw, r)
		sw.returned = true
	})
}

// instrumentAdmin counts every admin request except GET /metrics, which would
// otherwise dominate the admin class.
func (s *Server) instrumentAdmin(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/metrics" {
			next.ServeHTTP(w, r)
			return
		}
		sw := &statusWriter{ResponseWriter: w}
		defer s.observeRequest(sw, time.Now(), func() string { return classAdmin })
		next.ServeHTTP(sw, r)
		sw.returned = true
	})
}

// observeRequest runs deferred, so a handler that panics is counted too: with
// status 500 unless it had already written a status. The panic continues.
func (s *Server) observeRequest(sw *statusWriter, start time.Time, class func() string) {
	code := sw.code()
	if !sw.returned && sw.status == 0 {
		code = http.StatusInternalServerError
	}
	s.metrics.ObserveRequest(class(), code, time.Since(start))
}

func classOf(rest string) string {
	switch rest {
	case "/v2/pipeline", "/v3/pipeline":
		return classPipeline
	case "/v3/cursor":
		return classCursor
	}
	return classOther
}

func (s *Server) serveClient(w http.ResponseWriter, r *http.Request) {
	sw := w.(*statusWriter) // always wrapped by instrumentClient
	switch r.URL.Path {
	case "/healthz":
		sw.class = classHealth
		s.serveHealth(sw, r, true, "ok", "ok")
		return
	case "/readyz":
		sw.class = classHealth
		s.serveReadyz(sw, r)
		return
	}
	id, rest, ok := ResolveDB(r, s.cfg.BaseDomain)
	if !ok {
		writeErr(w, http.StatusNotFound, "not found")
		return
	}
	sw.class = classOf(rest)
	// Hrana clients probe GET /v2 and /v3 without credentials to pick a protocol version.
	if r.Method == http.MethodGet && (rest == "/v2" || rest == "/v3") {
		w.WriteHeader(http.StatusOK)
		return
	}
	tok, ok := bearerToken(r)
	if !ok {
		s.metrics.AuthFailure("invalid")
		writeErr(w, http.StatusUnauthorized, "missing bearer token")
		return
	}
	ctx := r.Context()
	grant, err := s.verifier.Verify(ctx, tok)
	switch {
	case errors.Is(err, auth.ErrUnauthenticated):
		s.metrics.AuthFailure(auth.FailureReason(err))
		writeErr(w, http.StatusUnauthorized, "invalid token")
		return
	case err != nil:
		slog.Error("client: verify token", "db", id, "err", err)
		writeErr(w, http.StatusInternalServerError, "internal error")
		return
	}
	db, err := s.store.GetDatabase(ctx, id)
	if err != nil {
		if errors.Is(err, meta.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "database not found")
			return
		}
		slog.Error("client: get database", "db", id, "err", err)
		writeErr(w, http.StatusInternalServerError, "internal error")
		return
	}
	if !grant.Allows(db) {
		s.metrics.AuthFailure("forbidden")
		writeErr(w, http.StatusNotFound, "database not found")
		return
	}
	if db.State == meta.StateReleased {
		writeNotOnNode(w)
		return
	}
	// Restored before the slots are taken, so requests waiting for the
	// same cold start do not run out of slot wait. A row offloaded after
	// this read is refused by Acquire and handled below.
	if s.tier.NeedsEnsure(id, db.State) {
		if err := s.coldStart(ctx, id); err != nil {
			s.writeColdStartErr(w, id, err)
			return
		}
	}
	// The slots are held until the hrana handler returns, so they cover the
	// whole response, including a streamed cursor.
	tenant := tenantKey(db)
	var h *dbmanager.Handle
	var releaseSlots func()
	for attempt := 0; ; attempt++ {
		release, ok := s.takeSlots(ctx, w, id, tenant)
		if !ok {
			return
		}
		h, err = s.manager.Acquire(ctx, id, s.openOptions(db))
		if attempt > 0 || !errors.Is(err, tier.ErrOffloaded) {
			releaseSlots = release
			break
		}
		// Offloaded after the row was read: restore it without holding
		// the slots, then take them again and retry once.
		release()
		if err := s.coldStart(ctx, id); err != nil {
			s.writeColdStartErr(w, id, err)
			return
		}
	}
	defer releaseSlots()
	if err != nil {
		if errors.Is(err, dbmanager.ErrUnavailable) {
			httperr.Unavailable(w, 1, "database is being restored")
			return
		}
		if errors.Is(err, tier.ErrOffloaded) {
			httperr.Unavailable(w, 1, "database is being restored from backup")
			return
		}
		if errors.Is(err, dbmanager.ErrClosed) {
			writeErr(w, http.StatusServiceUnavailable, "server shutting down")
			return
		}
		if errors.Is(err, tier.ErrReleased) || errors.Is(err, tier.ErrNotOnNode) {
			// Released after the row was read, or found owned elsewhere by
			// the ownership check of this open.
			writeNotOnNode(w)
			return
		}
		slog.Error("client: acquire database", "db", id, "err", err)
		writeErr(w, http.StatusInternalServerError, "internal error")
		return
	}
	target := hrana.Target{DBID: id, Tenant: tenant, ReadOnly: grant.ReadOnly, Handle: h, Meter: s.meter}
	if s.backups != nil {
		// Called by the handler only for a new stream, while h holds the
		// database open, so the func reports the lag of the instance h
		// references.
		target.BackupLag = func() func() time.Duration {
			lag := s.backups.UnsyncedAgeFunc(id)
			return func() time.Duration {
				// Not confirmed as this node's since the start (see
				// tier.Tierer.CheckOwner): a write acknowledged now
				// could be lost to a tombstone, so writes are refused
				// as if backups were behind.
				if s.backups.Fenced(id) {
					return math.MaxInt64
				}
				return lag()
			}
		}
	}
	r2 := r.Clone(hrana.WithTarget(ctx, target))
	r2.URL = &url.URL{Path: rest, RawQuery: r.URL.RawQuery}
	s.hrana.ServeHTTP(sw, r2)
	if r.Method == http.MethodPost && sw.ok() && isStreamPath(rest) {
		s.meter.MarkActive(id)
	}
}

// takeSlots takes the database slot of id, then the tenant slot, within
// slotWait. The database slot comes first, so requests queued on a busy
// database hold no tenant slot; every request takes them in this order. On
// failure it answers the request and returns false.
func (s *Server) takeSlots(ctx context.Context, w http.ResponseWriter, id, tenant string) (release func(), ok bool) {
	slotDeadline := time.Now().Add(s.slotWait)
	releaseSlot, ok := s.limiter.acquire(ctx, id, s.slotWait)
	if !ok {
		s.metrics.RejectConcurrency("database")
		writeErr(w, http.StatusServiceUnavailable, "too many concurrent requests for this database")
		return nil, false
	}
	releaseTenant, ok := s.tenants.acquire(ctx, tenant, time.Until(slotDeadline))
	if !ok {
		releaseSlot()
		s.metrics.RejectConcurrency("tenant")
		writeErr(w, http.StatusServiceUnavailable, "too many concurrent requests for this tenant")
		return nil, false
	}
	return func() { releaseTenant(); releaseSlot() }, true
}

// coldStart restores the offloaded database id, waiting at most
// --cold-start-timeout. The restore goes on after the wait ends.
func (s *Server) coldStart(ctx context.Context, id string) error {
	cctx, cancel := context.WithTimeout(ctx, s.cfg.ColdStartTimeout)
	defer cancel()
	return s.tier.Ensure(cctx, id)
}

// writeColdStartErr answers a request whose cold start did not complete.
// The tierer has logged a failed restore.
func (s *Server) writeColdStartErr(w http.ResponseWriter, id string, err error) {
	switch {
	case errors.Is(err, meta.ErrNotFound):
		writeErr(w, http.StatusNotFound, "database not found")
	case errors.Is(err, tier.ErrNotOnNode), errors.Is(err, tier.ErrReleased):
		writeNotOnNode(w)
	case errors.Is(err, dbmanager.ErrClosed):
		writeErr(w, http.StatusServiceUnavailable, "server shutting down")
	case errors.Is(err, tier.ErrOwnerUnchecked):
		slog.Warn("client: cold start refused; ownership not checked", "db", id, "err", err)
		httperr.Unavailable(w, 5, "database could not be restored from backup")
	case errors.Is(err, tier.ErrBackupsDisabled):
		writeErr(w, http.StatusServiceUnavailable, "database is offloaded and backups are disabled")
	case errors.Is(err, backup.ErrNoBackup):
		// Never served as an empty database: a listing that misses the
		// snapshot would then hide the data. A retry does not help.
		slog.Error("client: offloaded database has no backup; it cannot be restored", "db", id)
		writeErr(w, http.StatusServiceUnavailable, "database has no backup")
	case errors.Is(err, tier.ErrColdStartPending):
		httperr.Unavailable(w, 1, "database is being restored from backup")
	case errors.Is(err, tier.ErrBusy), errors.Is(err, dbmanager.ErrUnavailable):
		httperr.Unavailable(w, 1, "database is busy")
	default:
		slog.Warn("client: cold start failed", "db", id, "err", err)
		httperr.Unavailable(w, 1, "database could not be restored from backup")
	}
}

// openOptions returns the options database db is opened with.
func (s *Server) openOptions(db meta.Database) engine.OpenOptions {
	return engine.OpenOptions{
		MaxPageCount:     maxPageCount(db.MaxSizeBytes),
		ManualCheckpoint: s.backups != nil,
		MaxValueBytes:    s.cfg.MaxValueBytes,
		MaxSQLBytes:      s.cfg.MaxRequestBytes,
		MaxWALFactor:     s.cfg.MaxWALFactor,
		MinWALCapBytes:   s.cfg.MinWALCapBytes,
		OnWriteWait:      s.metrics.ObserveWriteWait,
	}
}

// tenantKey identifies the tenant of db for the per-tenant caps. A database
// with no tenant id is its own tenant.
func tenantKey(db meta.Database) string {
	if db.TenantID == "" {
		return "d:" + db.ID
	}
	return "t:" + db.TenantID
}

func isStreamPath(p string) bool {
	return p == "/v2/pipeline" || p == "/v3/pipeline" || p == "/v3/cursor"
}

// statusWriter captures the response status. It exposes the wrapped writer
// through Unwrap so http.ResponseController still reaches Flush and deadlines.
type statusWriter struct {
	http.ResponseWriter
	status int
	// returned is set when the wrapped handler returned without panicking.
	returned bool
	// class is the request class for the HTTP metrics, set by serveClient.
	class string
}

func (w *statusWriter) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

func (w *statusWriter) Flush() {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	_ = http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// code is the status for metrics; no write means an implicit 200.
func (w *statusWriter) code() int {
	if w.status == 0 {
		return http.StatusOK
	}
	return w.status
}

// ok reports whether the response status is 200; no write means an implicit 200.
func (w *statusWriter) ok() bool { return w.status == 0 || w.status == http.StatusOK }

// maxPageCount converts a size limit to pages. A positive limit smaller than
// one page yields 1, because 0 means unlimited.
func maxPageCount(maxSizeBytes int64) uint32 {
	if maxSizeBytes <= 0 {
		return 0
	}
	pages := max(maxSizeBytes/pageSize, 1)
	if pages > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(pages)
}

// Run binds the configured addresses and serves both listeners until ctx is canceled or one fails.
func (s *Server) Run(ctx context.Context) error {
	cl, err := net.Listen("tcp", s.cfg.Listen)
	if err != nil {
		s.closeResources()
		return fmt.Errorf("server: listen %s: %w", s.cfg.Listen, err)
	}
	al, err := net.Listen("tcp", s.cfg.AdminListen)
	if err != nil {
		cl.Close()
		s.closeResources()
		return fmt.Errorf("server: listen %s: %w", s.cfg.AdminListen, err)
	}
	return s.Serve(ctx, cl, al)
}

func (s *Server) serveHealth(w http.ResponseWriter, r *http.Request, ok bool, okBody, failBody string) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	body := okBody
	if !ok {
		w.WriteHeader(http.StatusServiceUnavailable)
		body = failBody
	}
	if r.Method != http.MethodHead {
		io.WriteString(w, body)
	}
}

// serveReadyz answers 503 until the server is serving and after shutdown
// begins. While serving it answers 200 with status "degraded" when a database
// is open whose writes are refused for lack of a backup, and "ok" otherwise.
func (s *Server) serveReadyz(w http.ResponseWriter, r *http.Request) {
	if !s.ready.Load() || (r.Method != http.MethodGet && r.Method != http.MethodHead) {
		s.serveHealth(w, r, s.ready.Load(), "", "not ready")
		return
	}
	body := `{"status":"ok"}`
	if s.backupsLagging() {
		body = `{"status":"degraded"}`
	}
	w.Header().Set("Content-Type", "application/json")
	if r.Method != http.MethodHead {
		io.WriteString(w, body)
	}
}

// backupsLagging reports whether an open database refuses writes: its
// unshipped frames are older than MaxUnsynced, or its ownership is not
// confirmed (fenced), as in the client path's BackupLag.
func (s *Server) backupsLagging() bool {
	if s.backups == nil {
		return false
	}
	return s.backups.AnyLagging(s.manager.OpenIDs(), s.cfg.MaxUnsynced)
}

// Serve serves the client and admin APIs on the given listeners until ctx is
// canceled or one fails. It takes ownership of the listeners and of the
// server's resources.
func (s *Server) Serve(ctx context.Context, cl, al net.Listener) error {
	slog.Info("sqlite-server started", "version", version.Version, "listen", cl.Addr().String(), "admin_listen", al.Addr().String())

	// The background loops outlive HTTP shutdown; closeResources stops them.
	bgCtx, bgCancel := context.WithCancel(context.WithoutCancel(ctx))
	s.bgCancel = bgCancel
	s.bg.Add(4)
	if s.backups != nil {
		s.bg.Add(1)
		go func() { defer s.bg.Done(); s.backups.SweepManifests(bgCtx, time.Minute) }()
	}
	if s.metaBackup != nil {
		s.bg.Add(1)
		go func() { defer s.bg.Done(); s.metaBackup.Run(bgCtx) }()
	}
	go func() { defer s.bg.Done(); s.meter.Run(bgCtx) }()
	go func() { defer s.bg.Done(); s.sampler.Run(bgCtx, s.manager.OpenIDs) }()
	go func() { defer s.bg.Done(); s.runPurge(bgCtx) }()
	go func() { defer s.bg.Done(); s.runStorageFlush(bgCtx) }()
	s.bg.Add(1)
	go func() { defer s.bg.Done(); s.trimmer.Run(bgCtx) }()
	if s.tier.Enabled() {
		s.bg.Add(1)
		go func() { defer s.bg.Done(); s.runOffloadSweep(bgCtx) }()
	}

	errc := make(chan error, 2)
	go func() { errc <- s.client.Serve(cl) }()
	go func() { errc <- s.admin.Serve(al) }()
	s.ready.Store(true)

	var runErr error
	select {
	case <-ctx.Done():
	case runErr = <-errc:
		if errors.Is(runErr, http.ErrServerClosed) {
			runErr = nil
		}
	}

	// One deadline bounds the whole shutdown. The HTTP drain may use half
	// of it; the final syncs, usage flush and final meta upload share the rest.
	s.ready.Store(false)
	start := time.Now()
	deadline := start.Add(s.cfg.ShutdownTimeout)
	s.shutdownDeadline.Store(deadline.UnixNano())
	if s.backups != nil {
		// Databases evicted during the drain are capped too.
		s.backups.SetDeadline(deadline)
	}
	sctx, cancel := context.WithDeadline(context.Background(), start.Add(s.cfg.ShutdownTimeout/2))
	defer cancel()
	for _, srv := range []*http.Server{s.client, s.admin} {
		if err := srv.Shutdown(sctx); err != nil {
			srv.Close()
			if runErr == nil {
				runErr = fmt.Errorf("server: shutdown: %w", err)
			}
		}
	}
	if err := s.closeResources(); err != nil && runErr == nil {
		runErr = err
	}
	return runErr
}

func (s *Server) sampleOnClose(id string) {
	if err := s.sampler.QueueOne(id); err != nil {
		slog.Error("metering: sample storage on close", "db", id, "err", err)
	}
}

func (s *Server) runStorageFlush(ctx context.Context) {
	t := time.NewTicker(storageFlushInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			fctx, cancel := context.WithTimeout(ctx, onCloseSampleTimeout)
			if err := s.sampler.Flush(fctx); err != nil && ctx.Err() == nil {
				slog.Error("metering: flush storage samples", "err", err)
			}
			if err := s.tier.FlushTouches(fctx); err != nil && ctx.Err() == nil {
				slog.Error("tier: flush last-use times", "err", err)
			}
			cancel()
		}
	}
}

// runOffloadSweep offloads idle databases every offloadSweepInterval until
// ctx ends.
func (s *Server) runOffloadSweep(ctx context.Context) {
	t := time.NewTicker(offloadSweepInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := s.tier.Sweep(ctx); err != nil && ctx.Err() == nil {
				slog.Error("tier: offload sweep", "err", err)
			}
		}
	}
}

// closeResources stops the background loops (if Serve started them), closes
// the databases, flushes the meter and closes the sink and store. It is safe
// to call more than once.
func (s *Server) closeResources() error {
	s.closeOnce.Do(func() { s.closeErr = s.doCloseResources() })
	return s.closeErr
}

// earlyUsageFlushMax caps the time the pre-sync usage flush may spend publishing.
const earlyUsageFlushMax = 2 * time.Second

func (s *Server) doCloseResources() error {
	s.registry.Close()
	if s.bgCancel != nil {
		s.bgCancel()
		s.bg.Wait()
	}
	// Cold starts hold the manager and write to the store: end them first.
	s.tier.Close()
	var errs []error
	deadline := time.Now().Add(s.cfg.ShutdownTimeout)
	if ns := s.shutdownDeadline.Load(); ns != 0 {
		deadline = time.Unix(0, ns)
	}
	// Commit usage before the final syncs, which can hold the meta writer for
	// a long time. One attempt: the store commit has its own timeout, and the
	// sink publish gets at most half of the remaining shutdown time so a slow
	// sink cannot use up the budget of the final syncs. Losing a few seconds
	// of usage is acceptable, so a failure is a warning. A publish timeout
	// drops that batch's sink delta for good: the batch is already committed
	// and is not re-queued.
	pctx, pcancel := context.WithTimeout(context.Background(), min(time.Until(deadline)/2, earlyUsageFlushMax))
	err := s.meter.Flush(pctx)
	pcancel()
	if err != nil {
		slog.Warn("server: flush usage before final syncs", "err", err)
	}
	if s.backups != nil {
		s.backups.SetDeadline(deadline)
	}
	if err := s.manager.Close(); err != nil {
		errs = append(errs, fmt.Errorf("server: close manager: %w", err))
	}
	if s.backups != nil {
		if err := s.backups.Close(); err != nil {
			errs = append(errs, fmt.Errorf("server: close backups: %w", err))
		}
	}
	if s.nodeUsage != nil {
		if err := s.nodeUsage.Close(); err != nil {
			errs = append(errs, fmt.Errorf("server: close node usage cache: %w", err))
		}
	}
	// The size-sample flush and the usage flush share the shutdown deadline
	// with the final syncs above; past it they fail fast. The final meta
	// upload has its own time limit, finalMetaBackupTimeout, and can run
	// past the deadline by that much.
	fctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	// Local store write: it must outlive the deadline, like the meter's commit.
	sfctx, scancel := context.WithTimeout(context.WithoutCancel(fctx), onCloseSampleTimeout)
	defer scancel()
	if err := s.sampler.Flush(sfctx); err != nil {
		errs = append(errs, fmt.Errorf("server: flush storage samples: %w", err))
	}
	// The closes above touched last use.
	if err := s.tier.FlushTouches(sfctx); err != nil {
		errs = append(errs, fmt.Errorf("server: flush last-use times: %w", err))
	}
	if err := s.meter.Close(fctx); err != nil {
		slog.Warn("server: flush usage at shutdown", "err", err)
	}
	if s.sinkCloser != nil {
		if err := s.sinkCloser.Close(); err != nil {
			errs = append(errs, fmt.Errorf("server: close usage sink: %w", err))
		}
	}
	if s.metaBackup != nil {
		// Every caller that writes to the meta store has returned, but a
		// backup-state save taken after its caller gave up can still be
		// committing; flush the queue so this upload holds the final state.
		// The flush has its own, shorter limit so a stuck writer cannot use
		// up the upload's.
		qctx, qcancel := context.WithTimeout(context.Background(), flushStatesTimeout)
		err := s.store.FlushBackupStates(qctx)
		qcancel()
		if err != nil {
			slog.Warn("server: flush backup states before the final meta backup", "err", err)
		}
		mctx, mcancel := context.WithTimeout(context.Background(), finalMetaBackupTimeout)
		defer mcancel()
		if err := s.metaBackup.Final(mctx); err != nil {
			errs = append(errs, fmt.Errorf("server: final meta backup: %w", err))
		}
	}
	if err := s.store.Close(); err != nil {
		errs = append(errs, fmt.Errorf("server: close store: %w", err))
	}
	if s.backupStore != nil {
		if err := s.backupStore.Close(); err != nil {
			errs = append(errs, fmt.Errorf("server: close backup store: %w", err))
		}
	}
	if s.unlockDataDir != nil {
		if err := s.unlockDataDir(); err != nil {
			errs = append(errs, fmt.Errorf("server: release data directory lock: %w", err))
		}
	}
	return errors.Join(errs...)
}

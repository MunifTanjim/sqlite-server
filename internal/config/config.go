// Package config loads server settings from flags and environment variables.
package config

import (
	"errors"
	"flag"
	"fmt"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/engine/capi"
)

const minAdminTokenLen = 32

const nodeIDPattern = `^[a-z0-9][a-z0-9-]{0,62}$`

var nodeIDRe = regexp.MustCompile(nodeIDPattern)

// ValidNodeID reports whether id is usable as a node id.
func ValidNodeID(id string) bool { return nodeIDRe.MatchString(id) }

type Config struct {
	Listen      string
	AdminListen string
	DataDir     string
	BaseDomain  string
	AdminToken  string
	KeyFile     string
	IdleTimeout time.Duration
	// MaxOpen is a soft limit on open databases.
	MaxOpen          int
	StreamTimeout    time.Duration
	ShutdownTimeout  time.Duration
	MaxRequestBytes  int64
	MaxResponseBytes int
	// MaxConcurrentPerDB caps the client requests in flight per database.
	MaxConcurrentPerDB int
	// MaxConcurrentPerTenant caps the client requests in flight per tenant.
	MaxConcurrentPerTenant int
	// MaxStreamsPerDB, MaxStreamsPerTenant and MaxStreams cap the open Hrana
	// streams.
	MaxStreamsPerDB     int
	MaxStreamsPerTenant int
	MaxStreams          int
	// MaxTxnAge bounds how long a transaction stays open between requests.
	MaxTxnAge time.Duration
	// MaxStreamAge bounds the lifetime of a stream.
	MaxStreamAge time.Duration
	// MaxStoredSQLPerStream and MaxStoredSQLBytesPerStream cap the SQL a
	// stream keeps with store_sql.
	MaxStoredSQLPerStream      int
	MaxStoredSQLBytesPerStream int
	// MaxStoredSQLBytesPerTenant and MaxStoredSQLBytes cap the store_sql bytes
	// held by all streams of one tenant and of the server.
	MaxStoredSQLBytesPerTenant int64
	MaxStoredSQLBytes          int64
	// ReadTimeout bounds reading a client request, body included.
	ReadTimeout time.Duration
	// HTTPIdleTimeout bounds how long an idle keep-alive client connection stays open.
	HTTPIdleTimeout time.Duration
	// Engine selects the engine library profile: "sqlite" or "turso".
	Engine string
	// EngineLib is the path of the engine library; it defaults by Engine.
	EngineLib string
	// StatementTimeout interrupts a statement that runs longer.
	StatementTimeout time.Duration
	// RequestTimeout bounds all statements of one pipeline or cursor request.
	RequestTimeout time.Duration
	// MaxValueBytes caps the length of a string or blob value in the engine.
	MaxValueBytes int64
	// EngineHeapLimit is the engine library's hard heap limit in bytes; 0
	// disables it.
	EngineHeapLimit int64
	// EngineTempDir is where the engine library puts its temporary files;
	// empty uses the system default.
	EngineTempDir string
	// MaxWALFactor caps a database's WAL at this multiple of its size limit or
	// file size, whichever is larger; MinWALCapBytes is the floor of the cap.
	MaxWALFactor   int
	MinWALCapBytes int64
	// MaxDBSize is the largest max_size_bytes any database may have.
	MaxDBSize int64
	// UsageSink selects where usage records are published: "none", "stdout",
	// "file:<path>" or "webhook:<url>".
	UsageSink string
	// UsageWebhookToken is sent as a Bearer token to a webhook sink.
	UsageWebhookToken string
	// UsageFlushInterval is how often counted usage is written to the store and sink.
	UsageFlushInterval time.Duration
	// StorageSampleInterval is how often the size of open databases is sampled.
	StorageSampleInterval time.Duration
	// NodeID names this node in the backup bucket; it is required with
	// BackupURL.
	NodeID string
	// BackupURL is the bucket URL backups are written to; empty disables backups.
	BackupURL string
	// BackupSyncInterval is how often new WAL frames are shipped.
	BackupSyncInterval time.Duration
	// MaxUnsynced is how long a database's writes may wait for a backup sync
	// before its writes are refused.
	MaxUnsynced time.Duration
	// BackupSnapshotInterval is how often a full snapshot is taken.
	BackupSnapshotInterval time.Duration
	// BackupRetention is how far back point-in-time restore reaches.
	BackupRetention time.Duration
	// BackupUploadConcurrency bounds backup uploads in flight.
	BackupUploadConcurrency int
	// DeletedRetention is how long a deleted database's backups are kept.
	DeletedRetention time.Duration
	// OffloadAfter is how long a database may go unopened before it is
	// offloaded to the backup bucket; 0 disables offload. It is ignored
	// while backups are off.
	OffloadAfter time.Duration
	// OffloadConcurrency bounds the offloads the idle sweep runs at once.
	OffloadConcurrency int
	// ColdStartTimeout is how long a request waits for an offloaded
	// database to be restored before it gets a retryable error.
	ColdStartTimeout time.Duration
	// RestoreDownloadConcurrency bounds the range requests of a cold start's
	// restore.
	RestoreDownloadConcurrency int
	// LogFormat is the log output format: "text" or "json".
	LogFormat string
}

const defaultMaxBytes = 10 << 20

// Defaults for limits that callers constructing Config directly may leave zero.
const (
	DefaultMaxConcurrentPerDB         = 8
	DefaultMaxConcurrentPerTenant     = 64
	DefaultMaxStreamsPerDB            = 128
	DefaultMaxStreamsPerTenant        = 1000
	DefaultMaxStreams                 = 10000
	DefaultMaxTxnAge                  = 30 * time.Second
	DefaultMaxStreamAge               = time.Hour
	DefaultMaxStoredSQLPerStream      = 1000
	DefaultMaxStoredSQLBytesPerStream = 4 << 20
	DefaultMaxStoredSQLBytesPerTenant = 256 << 20
	DefaultMaxStoredSQLBytes          = 1 << 30
	DefaultReadTimeout                = 30 * time.Second
	DefaultHTTPIdleTimeout            = 120 * time.Second
	DefaultEngine                     = "sqlite"
	DefaultStatementTimeout           = 30 * time.Second
	DefaultRequestTimeout             = 60 * time.Second
	DefaultMaxValueBytes              = 32 << 20
	DefaultMaxWALFactor               = 4
	DefaultMinWALCapBytes             = 256 << 20
	DefaultMaxDBSize                  = 1 << 30
	DefaultUsageSink                  = "none"
	DefaultUsageFlushInterval         = 30 * time.Second
	DefaultStorageSampleInterval      = 5 * time.Minute

	DefaultBackupSyncInterval     = time.Second
	DefaultMaxUnsynced            = 2 * time.Second
	DefaultBackupSnapshotInterval = 24 * time.Hour
	DefaultBackupRetention        = 168 * time.Hour

	DefaultBackupUploadConcurrency = 64
	DefaultMaxOpen                 = 10000
	DefaultDeletedRetention        = 168 * time.Hour
	DefaultLogFormat               = "text"
	DefaultOffloadAfter            = 168 * time.Hour
	DefaultOffloadConcurrency      = 4

	DefaultColdStartTimeout           = 10 * time.Second
	DefaultRestoreDownloadConcurrency = 8
)

// Load parses args (without the program name). Precedence: flag, then
// environment variable SQLITE_SERVER_<FLAG_NAME>, then default.
func Load(args []string, env func(string) string) (Config, error) {
	if env == nil {
		env = func(string) string { return "" }
	}
	c := Config{
		Listen:           ":8080",
		AdminListen:      "127.0.0.1:8081",
		DataDir:          "./data",
		IdleTimeout:      60 * time.Second,
		StreamTimeout:    15 * time.Second,
		ShutdownTimeout:  30 * time.Second,
		MaxRequestBytes:  defaultMaxBytes,
		MaxResponseBytes: defaultMaxBytes,

		MaxConcurrentPerDB:     DefaultMaxConcurrentPerDB,
		MaxConcurrentPerTenant: DefaultMaxConcurrentPerTenant,
		MaxStreamsPerDB:        DefaultMaxStreamsPerDB,
		MaxStreamsPerTenant:    DefaultMaxStreamsPerTenant,
		MaxStreams:             DefaultMaxStreams,
		MaxTxnAge:              DefaultMaxTxnAge,
		MaxStreamAge:           DefaultMaxStreamAge,
		ReadTimeout:            DefaultReadTimeout,

		MaxStoredSQLPerStream:      DefaultMaxStoredSQLPerStream,
		MaxStoredSQLBytesPerStream: DefaultMaxStoredSQLBytesPerStream,
		MaxStoredSQLBytesPerTenant: DefaultMaxStoredSQLBytesPerTenant,
		MaxStoredSQLBytes:          DefaultMaxStoredSQLBytes,

		HTTPIdleTimeout:  DefaultHTTPIdleTimeout,
		Engine:           DefaultEngine,
		StatementTimeout: DefaultStatementTimeout,
		RequestTimeout:   DefaultRequestTimeout,
		MaxValueBytes:    DefaultMaxValueBytes,
		MaxWALFactor:     DefaultMaxWALFactor,
		MinWALCapBytes:   DefaultMinWALCapBytes,
		MaxDBSize:        DefaultMaxDBSize,

		UsageSink:             DefaultUsageSink,
		UsageFlushInterval:    DefaultUsageFlushInterval,
		StorageSampleInterval: DefaultStorageSampleInterval,

		BackupSyncInterval:      DefaultBackupSyncInterval,
		MaxUnsynced:             DefaultMaxUnsynced,
		BackupSnapshotInterval:  DefaultBackupSnapshotInterval,
		BackupRetention:         DefaultBackupRetention,
		BackupUploadConcurrency: DefaultBackupUploadConcurrency,
		MaxOpen:                 DefaultMaxOpen,
		DeletedRetention:        DefaultDeletedRetention,
		LogFormat:               DefaultLogFormat,
		OffloadAfter:            DefaultOffloadAfter,
		OffloadConcurrency:      DefaultOffloadConcurrency,

		ColdStartTimeout:           DefaultColdStartTimeout,
		RestoreDownloadConcurrency: DefaultRestoreDownloadConcurrency,
	}
	fs := flag.NewFlagSet("sqlite-server", flag.ContinueOnError)
	fs.StringVar(&c.Listen, "listen", c.Listen, "client listen address")
	fs.StringVar(&c.AdminListen, "admin-listen", c.AdminListen, "admin listen address")
	fs.StringVar(&c.DataDir, "data-dir", c.DataDir, "data directory")
	fs.StringVar(&c.BaseDomain, "base-domain", "", "base domain for <id>.<base-domain> addressing")
	fs.StringVar(&c.AdminToken, "admin-token", "", "admin API token (at least 32 characters)")
	fs.StringVar(&c.KeyFile, "key-file", "", "token signing key file, must exist; create with sqlite-server token-key (default <data-dir>/token-key.pem)")
	fs.DurationVar(&c.IdleTimeout, "idle-timeout", c.IdleTimeout, "idle time before a database is closed")
	fs.IntVar(&c.MaxOpen, "max-open", c.MaxOpen, "maximum open databases")
	fs.DurationVar(&c.StreamTimeout, "stream-timeout", c.StreamTimeout, "idle time before a stream expires")
	fs.DurationVar(&c.ShutdownTimeout, "shutdown-timeout", c.ShutdownTimeout, "graceful shutdown timeout")
	fs.Int64Var(&c.MaxRequestBytes, "max-request-bytes", c.MaxRequestBytes, "maximum request body size")
	fs.IntVar(&c.MaxResponseBytes, "max-response-bytes", c.MaxResponseBytes, "maximum pipeline response size")
	fs.IntVar(&c.MaxConcurrentPerDB, "max-concurrent-per-db", c.MaxConcurrentPerDB, "maximum client requests in flight per database")
	fs.IntVar(&c.MaxConcurrentPerTenant, "max-concurrent-per-tenant", c.MaxConcurrentPerTenant, "maximum client requests in flight per tenant")
	fs.IntVar(&c.MaxStreamsPerDB, "max-streams-per-db", c.MaxStreamsPerDB, "maximum open streams per database")
	fs.IntVar(&c.MaxStreamsPerTenant, "max-streams-per-tenant", c.MaxStreamsPerTenant, "maximum open streams per tenant")
	fs.IntVar(&c.MaxStreams, "max-streams", c.MaxStreams, "maximum open streams")
	fs.DurationVar(&c.MaxTxnAge, "max-txn-age", c.MaxTxnAge, "time a transaction may stay open between requests")
	fs.DurationVar(&c.MaxStreamAge, "max-stream-age", c.MaxStreamAge, "maximum lifetime of a stream")
	fs.IntVar(&c.MaxStoredSQLPerStream, "max-stored-sql-per-stream", c.MaxStoredSQLPerStream, "maximum store_sql statements per stream")
	fs.IntVar(&c.MaxStoredSQLBytesPerStream, "max-stored-sql-bytes-per-stream", c.MaxStoredSQLBytesPerStream, "maximum total size of store_sql statements per stream")
	fs.Int64Var(&c.MaxStoredSQLBytesPerTenant, "max-stored-sql-bytes-per-tenant", c.MaxStoredSQLBytesPerTenant, "maximum total size of store_sql statements of all streams of a tenant")
	fs.Int64Var(&c.MaxStoredSQLBytes, "max-stored-sql-bytes", c.MaxStoredSQLBytes, "maximum total size of store_sql statements of all streams")
	fs.DurationVar(&c.ReadTimeout, "read-timeout", c.ReadTimeout, "time limit for reading a client request")
	fs.DurationVar(&c.HTTPIdleTimeout, "http-idle-timeout", c.HTTPIdleTimeout, "idle keep-alive time for client connections")
	fs.StringVar(&c.Engine, "engine", c.Engine, `database engine: "sqlite", or "turso" (incomplete)`)
	fs.StringVar(&c.EngineLib, "engine-lib", c.EngineLib, "path of the engine library (default lib/<os>_<arch>/ for the engine)")
	fs.DurationVar(&c.StatementTimeout, "statement-timeout", c.StatementTimeout, "time limit for one statement")
	fs.DurationVar(&c.RequestTimeout, "request-timeout", c.RequestTimeout, "time limit for all statements of one pipeline or cursor request")
	fs.Int64Var(&c.MaxValueBytes, "max-value-bytes", c.MaxValueBytes, "maximum size of a string or blob value (sqlite engine)")
	fs.Int64Var(&c.EngineHeapLimit, "engine-heap-limit", c.EngineHeapLimit, "hard heap limit of the engine library in bytes; 0 disables it (sqlite engine)")
	fs.StringVar(&c.EngineTempDir, "engine-temp-dir", c.EngineTempDir, "directory for the engine's temporary files; empty uses the system default")
	fs.IntVar(&c.MaxWALFactor, "max-wal-factor", c.MaxWALFactor, "refuse writes when a database's WAL exceeds this multiple of its size limit or file size")
	fs.Int64Var(&c.MinWALCapBytes, "min-wal-cap", c.MinWALCapBytes, "smallest WAL size in bytes at which writes are refused")
	fs.Int64Var(&c.MaxDBSize, "max-db-size", c.MaxDBSize, "largest max_size_bytes in bytes that a database may be given")
	fs.StringVar(&c.UsageSink, "usage-sink", c.UsageSink, `usage record sink: "none", "stdout", "file:<path>" or "webhook:<url>"`)
	fs.StringVar(&c.UsageWebhookToken, "usage-webhook-token", "", "Bearer token sent to a webhook usage sink")
	fs.DurationVar(&c.UsageFlushInterval, "usage-flush-interval", c.UsageFlushInterval, "interval for flushing usage counters")
	fs.DurationVar(&c.StorageSampleInterval, "storage-sample-interval", c.StorageSampleInterval, "interval for sampling database sizes")
	fs.StringVar(&c.NodeID, "node-id", "", "node id used in backup bucket keys (lowercase letters, digits and hyphens, at most 63 characters); required with --backup-url")
	fs.StringVar(&c.BackupURL, "backup-url", "", "backup bucket URL (file://, s3://, gs://, azblob://); empty disables backups")
	fs.DurationVar(&c.BackupSyncInterval, "backup-sync-interval", c.BackupSyncInterval, "interval for shipping new changes to the backup bucket")
	fs.DurationVar(&c.MaxUnsynced, "max-unsynced", c.MaxUnsynced, "refuse a database's writes once they have waited this long for a backup sync")
	fs.DurationVar(&c.BackupSnapshotInterval, "backup-snapshot-interval", c.BackupSnapshotInterval, "interval between full backup snapshots")
	fs.DurationVar(&c.BackupRetention, "backup-retention", c.BackupRetention, "how long backups are kept for point-in-time restore")
	fs.IntVar(&c.BackupUploadConcurrency, "backup-upload-concurrency", c.BackupUploadConcurrency, "maximum backup uploads in flight")
	fs.DurationVar(&c.DeletedRetention, "deleted-retention", c.DeletedRetention, "how long a deleted database's backups are kept")
	fs.DurationVar(&c.OffloadAfter, "offload-after", c.OffloadAfter, "offload a database to the backup bucket after it goes this long unopened; 0 disables (needs --backup-url)")
	fs.IntVar(&c.OffloadConcurrency, "offload-concurrency", c.OffloadConcurrency, "maximum offloads the idle sweep runs at once")
	fs.DurationVar(&c.ColdStartTimeout, "cold-start-timeout", c.ColdStartTimeout, "how long a request waits for an offloaded database to be restored before it gets HTTP 503")
	fs.IntVar(&c.RestoreDownloadConcurrency, "restore-download-concurrency", c.RestoreDownloadConcurrency, "maximum range requests in flight while an offloaded database is restored")
	fs.StringVar(&c.LogFormat, "log-format", c.LogFormat, `log format: "text" or "json"`)

	// Apply env values as defaults, so explicit flags override them.
	// explicit records the flags set by either.
	var envErr error
	explicit := map[string]bool{}
	fs.VisitAll(func(f *flag.Flag) {
		name := "SQLITE_SERVER_" + strings.ToUpper(strings.ReplaceAll(f.Name, "-", "_"))
		if v := env(name); v != "" {
			explicit[f.Name] = true
			if err := f.Value.Set(v); err != nil && envErr == nil {
				envErr = fmt.Errorf("config: %s: %w", name, err)
			}
		}
	})
	if envErr != nil {
		return Config{}, envErr
	}
	if err := fs.Parse(args); err != nil {
		return Config{}, err
	}
	if fs.NArg() > 0 {
		return Config{}, fmt.Errorf("config: unexpected argument %q", fs.Arg(0))
	}
	fs.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
	// The default applies only with backups; an explicit value needs them.
	if explicit["offload-after"] && c.OffloadAfter > 0 && c.BackupURL == "" {
		return Config{}, errors.New("config: offload-after needs backup-url; set offload-after to 0 or set backup-url")
	}
	if c.EngineLib == "" {
		c.EngineLib = capi.DefaultLibPath(capi.Profile(c.Engine))
	}
	if c.KeyFile == "" {
		c.KeyFile = filepath.Join(c.DataDir, "token-key.pem")
	}
	if len(c.AdminToken) < minAdminTokenLen {
		return Config{}, errors.New("config: admin token is required and must be at least " + strconv.Itoa(minAdminTokenLen) + " characters")
	}
	if err := c.validateLimits(); err != nil {
		return Config{}, err
	}
	return c, nil
}

func (c Config) validateLimits() error {
	if c.LogFormat != "text" && c.LogFormat != "json" {
		return fmt.Errorf(`config: log-format must be "text" or "json", got %q`, c.LogFormat)
	}
	if c.Engine != string(capi.ProfileSQLite) && c.Engine != string(capi.ProfileTurso) {
		return fmt.Errorf(`config: engine must be "sqlite" or "turso", got %q`, c.Engine)
	}
	for _, d := range []struct {
		name string
		v    time.Duration
	}{
		{"idle-timeout", c.IdleTimeout},
		{"stream-timeout", c.StreamTimeout},
		{"max-txn-age", c.MaxTxnAge},
		{"max-stream-age", c.MaxStreamAge},
		{"shutdown-timeout", c.ShutdownTimeout},
		{"read-timeout", c.ReadTimeout},
		{"http-idle-timeout", c.HTTPIdleTimeout},
		{"statement-timeout", c.StatementTimeout},
		{"request-timeout", c.RequestTimeout},
		{"usage-flush-interval", c.UsageFlushInterval},
		{"storage-sample-interval", c.StorageSampleInterval},
		{"backup-sync-interval", c.BackupSyncInterval},
		{"max-unsynced", c.MaxUnsynced},
		{"backup-snapshot-interval", c.BackupSnapshotInterval},
		{"backup-retention", c.BackupRetention},
		{"deleted-retention", c.DeletedRetention},
		{"cold-start-timeout", c.ColdStartTimeout},
	} {
		if d.v <= 0 {
			return fmt.Errorf("config: %s must be positive, got %s", d.name, d.v)
		}
	}
	// A delayed sync shows in the unsynced age only after two sync intervals.
	if c.MaxUnsynced < 2*c.BackupSyncInterval {
		return fmt.Errorf("config: max-unsynced must be at least twice backup-sync-interval, got %s and %s", c.MaxUnsynced, c.BackupSyncInterval)
	}
	if c.BackupRetention < c.BackupSnapshotInterval {
		return errors.New("config: backup-retention must be at least backup-snapshot-interval")
	}
	for _, n := range []struct {
		name string
		v    int64
	}{
		{"max-request-bytes", c.MaxRequestBytes},
		{"max-response-bytes", int64(c.MaxResponseBytes)},
		{"max-concurrent-per-db", int64(c.MaxConcurrentPerDB)},
		{"max-concurrent-per-tenant", int64(c.MaxConcurrentPerTenant)},
		{"max-streams-per-db", int64(c.MaxStreamsPerDB)},
		{"max-streams-per-tenant", int64(c.MaxStreamsPerTenant)},
		{"max-streams", int64(c.MaxStreams)},
		{"max-stored-sql-per-stream", int64(c.MaxStoredSQLPerStream)},
		{"max-stored-sql-bytes-per-stream", int64(c.MaxStoredSQLBytesPerStream)},
		{"max-stored-sql-bytes-per-tenant", c.MaxStoredSQLBytesPerTenant},
		{"max-stored-sql-bytes", c.MaxStoredSQLBytes},
		{"max-value-bytes", c.MaxValueBytes},
		{"max-open", int64(c.MaxOpen)},
		{"max-wal-factor", int64(c.MaxWALFactor)},
		{"min-wal-cap", c.MinWALCapBytes},
		{"max-db-size", c.MaxDBSize},
		{"backup-upload-concurrency", int64(c.BackupUploadConcurrency)},
		{"offload-concurrency", int64(c.OffloadConcurrency)},
		{"restore-download-concurrency", int64(c.RestoreDownloadConcurrency)},
	} {
		if n.v <= 0 {
			return fmt.Errorf("config: %s must be positive, got %d", n.name, n.v)
		}
	}
	if c.BackupURL != "" && c.NodeID == "" {
		return errors.New("config: node-id is required with backup-url")
	}
	if c.NodeID != "" && !ValidNodeID(c.NodeID) {
		return fmt.Errorf("config: node-id must match %s, got %q", nodeIDPattern, c.NodeID)
	}
	if c.OffloadAfter < 0 {
		return fmt.Errorf("config: offload-after must not be negative, got %s", c.OffloadAfter)
	}
	if c.EngineHeapLimit < 0 {
		return fmt.Errorf("config: engine-heap-limit must not be negative, got %d", c.EngineHeapLimit)
	}
	return nil
}

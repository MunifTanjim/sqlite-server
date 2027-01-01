package config

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/engine/capi"
)

var tok = strings.Repeat("a", 32)

func envOf(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestDefaults(t *testing.T) {
	c, err := Load([]string{"--admin-token", tok}, envOf(nil))
	if err != nil {
		t.Fatal(err)
	}
	if c.Listen != ":8080" || c.AdminListen != "127.0.0.1:8081" || c.DataDir != "./data" ||
		c.IdleTimeout != 60*time.Second || c.StreamTimeout != 15*time.Second || c.ShutdownTimeout != 30*time.Second ||
		c.MaxRequestBytes != 10<<20 || c.MaxResponseBytes != 10<<20 || c.BaseDomain != "" {
		t.Fatalf("unexpected defaults: %+v", c)
	}
	if c.MaxConcurrentPerDB != 8 || c.MaxStreamsPerDB != 128 || c.MaxStreams != 10000 ||
		c.ReadTimeout != 30*time.Second || c.HTTPIdleTimeout != 120*time.Second {
		t.Fatalf("unexpected limit defaults: %+v", c)
	}
	if c.MaxConcurrentPerTenant != 64 || c.MaxStreamsPerTenant != 1000 {
		t.Fatalf("MaxConcurrentPerTenant = %d, MaxStreamsPerTenant = %d", c.MaxConcurrentPerTenant, c.MaxStreamsPerTenant)
	}
	if c.MaxTxnAge != 30*time.Second || c.MaxStreamAge != time.Hour {
		t.Fatalf("MaxTxnAge = %v, MaxStreamAge = %v", c.MaxTxnAge, c.MaxStreamAge)
	}
	if c.MaxStoredSQLPerStream != 1000 || c.MaxStoredSQLBytesPerStream != 4<<20 ||
		c.MaxStoredSQLBytesPerTenant != 256<<20 || c.MaxStoredSQLBytes != 1<<30 {
		t.Fatalf("unexpected stored SQL defaults: %+v", c)
	}
	if c.MaxDBSize != 1<<30 {
		t.Fatalf("MaxDBSize = %d, want %d", c.MaxDBSize, 1<<30)
	}
	if c.Engine != "sqlite" || c.EngineLib != capi.DefaultLibPath(capi.ProfileSQLite) || c.StatementTimeout != 30*time.Second ||
		c.RequestTimeout != 60*time.Second {
		t.Fatalf("unexpected engine defaults: %+v", c)
	}
	if c.UsageSink != "none" || c.UsageWebhookToken != "" || c.UsageFlushInterval != 30*time.Second || c.StorageSampleInterval != 5*time.Minute {
		t.Fatalf("unexpected metering defaults: %+v", c)
	}
	if c.MaxValueBytes != 32<<20 || c.EngineHeapLimit != 0 {
		t.Fatalf("MaxValueBytes = %d, EngineHeapLimit = %d", c.MaxValueBytes, c.EngineHeapLimit)
	}
	if c.MaxWALFactor != 4 || c.MinWALCapBytes != 256<<20 {
		t.Fatalf("MaxWALFactor = %d, MinWALCapBytes = %d", c.MaxWALFactor, c.MinWALCapBytes)
	}
	if c.BackupUploadConcurrency != 64 || c.MaxOpen != 10000 {
		t.Fatalf("BackupUploadConcurrency = %d, MaxOpen = %d", c.BackupUploadConcurrency, c.MaxOpen)
	}
	if c.KeyFile != filepath.Join("./data", "token-key.pem") {
		t.Fatalf("KeyFile = %q", c.KeyFile)
	}
}

func TestEnvOverride(t *testing.T) {
	c, err := Load(nil, envOf(map[string]string{
		"SQLITE_SERVER_ADMIN_TOKEN":    tok,
		"SQLITE_SERVER_STREAM_TIMEOUT": "3s",
		"SQLITE_SERVER_DATA_DIR":       "/x",
		"SQLITE_SERVER_BASE_DOMAIN":    "db.example.com",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if c.StreamTimeout != 3*time.Second || c.DataDir != "/x" || c.BaseDomain != "db.example.com" {
		t.Fatalf("%+v", c)
	}
	if c.KeyFile != "/x/token-key.pem" {
		t.Fatalf("KeyFile = %q", c.KeyFile)
	}
}

func TestFlagBeatsEnv(t *testing.T) {
	c, err := Load([]string{"--listen", ":1"}, envOf(map[string]string{
		"SQLITE_SERVER_ADMIN_TOKEN": tok,
		"SQLITE_SERVER_LISTEN":      ":2",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if c.Listen != ":1" {
		t.Fatalf("Listen = %q", c.Listen)
	}
}

func TestAdminTokenValidation(t *testing.T) {
	if _, err := Load(nil, envOf(nil)); err == nil {
		t.Fatal("missing token accepted")
	}
	if _, err := Load([]string{"--admin-token", "short"}, envOf(nil)); err == nil {
		t.Fatal("short token accepted")
	}
}

func TestBadEnvValue(t *testing.T) {
	_, err := Load(nil, envOf(map[string]string{"SQLITE_SERVER_ADMIN_TOKEN": tok, "SQLITE_SERVER_IDLE_TIMEOUT": "x"}))
	if err == nil {
		t.Fatal("bad duration accepted")
	}
}

func TestLimitFlags(t *testing.T) {
	c, err := Load([]string{"--admin-token", tok, "--max-concurrent-per-db", "3", "--max-streams-per-db", "4",
		"--max-streams", "5", "--read-timeout", "7s", "--http-idle-timeout", "9s"},
		envOf(map[string]string{"SQLITE_SERVER_MAX_CONCURRENT_PER_DB": "2"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.MaxConcurrentPerDB != 3 || c.MaxStreamsPerDB != 4 || c.MaxStreams != 5 ||
		c.ReadTimeout != 7*time.Second || c.HTTPIdleTimeout != 9*time.Second {
		t.Fatalf("%+v", c)
	}
	c, err = Load([]string{"--admin-token", tok}, envOf(map[string]string{"SQLITE_SERVER_MAX_CONCURRENT_PER_DB": "2"}))
	if err != nil || c.MaxConcurrentPerDB != 2 {
		t.Fatalf("env: %v %+v", err, c)
	}
}

func TestRejectsNonPositive(t *testing.T) {
	for _, flag := range []string{
		"--shutdown-timeout", "--idle-timeout", "--stream-timeout", "--max-txn-age", "--max-stream-age", "--read-timeout", "--http-idle-timeout", "--statement-timeout", "--request-timeout",
		"--usage-flush-interval", "--storage-sample-interval",
		"--backup-sync-interval", "--backup-snapshot-interval", "--backup-retention", "--deleted-retention", "--max-unsynced",
	} {
		for _, v := range []string{"0s", "-1s"} {
			if _, err := Load([]string{"--admin-token", tok, flag, v}, envOf(nil)); err == nil {
				t.Errorf("%s=%s accepted", flag, v)
			}
		}
	}
	for _, flag := range []string{
		"--max-request-bytes", "--max-response-bytes", "--max-concurrent-per-db", "--max-streams-per-db", "--max-streams",
		"--max-stored-sql-per-stream", "--max-stored-sql-bytes-per-stream", "--max-stored-sql-bytes-per-tenant", "--max-stored-sql-bytes", "--max-value-bytes",
		"--max-wal-factor", "--min-wal-cap", "--max-db-size",
	} {
		for _, v := range []string{"0", "-1"} {
			if _, err := Load([]string{"--admin-token", tok, flag, v}, envOf(nil)); err == nil {
				t.Errorf("%s=%s accepted", flag, v)
			}
		}
	}
}

func TestEngineFlags(t *testing.T) {
	c, err := Load([]string{"--admin-token", tok, "--engine", "turso", "--engine-lib", "/x/lib.so", "--statement-timeout", "5s"},
		envOf(map[string]string{"SQLITE_SERVER_ENGINE": "sqlite", "SQLITE_SERVER_STATEMENT_TIMEOUT": "9s"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.Engine != "turso" || c.EngineLib != "/x/lib.so" || c.StatementTimeout != 5*time.Second {
		t.Fatalf("%+v", c)
	}
	c, err = Load([]string{"--admin-token", tok}, envOf(map[string]string{"SQLITE_SERVER_ENGINE": "turso", "SQLITE_SERVER_ENGINE_LIB": "/y.so"}))
	if err != nil || c.Engine != "turso" || c.EngineLib != "/y.so" {
		t.Fatalf("env: %v %+v", err, c)
	}
}

func TestRejectsUnknownEngine(t *testing.T) {
	_, err := Load([]string{"--admin-token", tok, "--engine", "capi"}, envOf(nil))
	if err == nil || !strings.Contains(err.Error(), `"sqlite" or "turso"`) {
		t.Errorf("err = %v, want it to name %q", err, `"sqlite" or "turso"`)
	}
}

func TestEngineLibDefaultFollowsEngine(t *testing.T) {
	c, err := Load([]string{"--admin-token", tok, "--engine", "turso"}, envOf(nil))
	if err != nil {
		t.Fatal(err)
	}
	if want := capi.DefaultLibPath(capi.ProfileTurso); c.EngineLib != want {
		t.Errorf("EngineLib = %q, want %q", c.EngineLib, want)
	}
}

func TestBackupDefaults(t *testing.T) {
	c, err := Load([]string{"--admin-token", tok}, envOf(nil))
	if err != nil {
		t.Fatal(err)
	}
	if c.BackupURL != "" || c.BackupSyncInterval != time.Second || c.BackupSnapshotInterval != 24*time.Hour ||
		c.BackupRetention != 168*time.Hour || c.DeletedRetention != 168*time.Hour || c.MaxUnsynced != 2*time.Second {
		t.Fatalf("unexpected backup defaults: %+v", c)
	}
}

func TestBackupFlagsAndEnv(t *testing.T) {
	c, err := Load([]string{"--admin-token", tok, "--backup-sync-interval", "2s"},
		envOf(map[string]string{"SQLITE_SERVER_BACKUP_URL": "file:///b", "SQLITE_SERVER_NODE_ID": "n1", "SQLITE_SERVER_BACKUP_RETENTION": "48h", "SQLITE_SERVER_MAX_UNSYNCED": "5s"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.BackupURL != "file:///b" || c.BackupRetention != 48*time.Hour || c.BackupSyncInterval != 2*time.Second || c.MaxUnsynced != 5*time.Second {
		t.Fatalf("got %+v", c)
	}
}

func TestBackupRetentionBelowSnapshotInterval(t *testing.T) {
	_, err := Load([]string{"--admin-token", tok, "--backup-retention", "1h", "--backup-snapshot-interval", "2h"}, envOf(nil))
	if err == nil || !strings.Contains(err.Error(), "backup-retention must be at least backup-snapshot-interval") {
		t.Fatalf("got %v", err)
	}
}

func TestOpenLimitFlags(t *testing.T) {
	c, err := Load([]string{"--admin-token", tok, "--max-open", "500", "--backup-upload-concurrency", "8"}, envOf(nil))
	if err != nil {
		t.Fatal(err)
	}
	if c.MaxOpen != 500 || c.BackupUploadConcurrency != 8 {
		t.Fatalf("MaxOpen = %d, BackupUploadConcurrency = %d", c.MaxOpen, c.BackupUploadConcurrency)
	}
	for _, f := range []string{"--max-open", "--backup-upload-concurrency"} {
		if _, err := Load([]string{"--admin-token", tok, f, "0"}, envOf(nil)); err == nil {
			t.Fatalf("%s 0 accepted", f)
		}
	}
}

func TestOpenLimitEnv(t *testing.T) {
	for _, k := range []string{"SQLITE_SERVER_MAX_OPEN", "SQLITE_SERVER_BACKUP_UPLOAD_CONCURRENCY"} {
		if _, err := Load([]string{"--admin-token", tok}, envOf(map[string]string{k: "0"})); err == nil {
			t.Errorf("%s=0 accepted", k)
		}
	}
	c, err := Load([]string{"--admin-token", tok}, envOf(map[string]string{
		"SQLITE_SERVER_MAX_OPEN":                  "7",
		"SQLITE_SERVER_BACKUP_UPLOAD_CONCURRENCY": "7",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if c.MaxOpen != 7 || c.BackupUploadConcurrency != 7 {
		t.Fatalf("MaxOpen = %d, BackupUploadConcurrency = %d, want 7", c.MaxOpen, c.BackupUploadConcurrency)
	}
}

func TestEngineMemoryLimits(t *testing.T) {
	c, err := Load([]string{"--admin-token", tok, "--max-value-bytes", "1024"},
		envOf(map[string]string{"SQLITE_SERVER_ENGINE_HEAP_LIMIT": "1073741824"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.MaxValueBytes != 1024 || c.EngineHeapLimit != 1<<30 {
		t.Fatalf("MaxValueBytes = %d, EngineHeapLimit = %d", c.MaxValueBytes, c.EngineHeapLimit)
	}
	if _, err := Load([]string{"--admin-token", tok, "--engine-heap-limit", "-1"}, envOf(nil)); err == nil {
		t.Fatal("--engine-heap-limit -1 accepted")
	}
}

func TestEngineTempDir(t *testing.T) {
	c, err := Load([]string{"--admin-token", tok}, envOf(nil))
	if err != nil || c.EngineTempDir != "" {
		t.Fatalf("default: dir = %q, err = %v", c.EngineTempDir, err)
	}
	c, err = Load([]string{"--admin-token", tok}, envOf(map[string]string{"SQLITE_SERVER_ENGINE_TEMP_DIR": "/var/tmp/x"}))
	if err != nil || c.EngineTempDir != "/var/tmp/x" {
		t.Fatalf("env: dir = %q, err = %v", c.EngineTempDir, err)
	}
}

func TestLogFormat(t *testing.T) {
	c, err := Load([]string{"--admin-token", tok}, envOf(nil))
	if err != nil || c.LogFormat != "text" {
		t.Fatalf("default: %q, %v", c.LogFormat, err)
	}
	c, err = Load([]string{"--admin-token", tok, "--log-format", "json"}, envOf(nil))
	if err != nil || c.LogFormat != "json" {
		t.Fatalf("flag: %q, %v", c.LogFormat, err)
	}
	c, err = Load([]string{"--admin-token", tok}, envOf(map[string]string{"SQLITE_SERVER_LOG_FORMAT": "json"}))
	if err != nil || c.LogFormat != "json" {
		t.Fatalf("env: %q, %v", c.LogFormat, err)
	}
	if _, err := Load([]string{"--admin-token", tok, "--log-format", "xml"}, envOf(nil)); err == nil {
		t.Fatal("expected an error for --log-format xml")
	}
}

func TestMaxUnsyncedBelowTwoSyncIntervals(t *testing.T) {
	_, err := Load([]string{"--admin-token", tok, "--max-unsynced", "3s", "--backup-sync-interval", "2s"}, envOf(nil))
	if err == nil || !strings.Contains(err.Error(), "max-unsynced") || !strings.Contains(err.Error(), "backup-sync-interval") {
		t.Fatalf("got %v", err)
	}
	if _, err := Load([]string{"--admin-token", tok, "--max-unsynced", "4s", "--backup-sync-interval", "2s"}, envOf(nil)); err != nil {
		t.Fatal(err)
	}
}

func TestOffloadDefaults(t *testing.T) {
	c, err := Load([]string{"--admin-token", tok}, envOf(nil))
	if err != nil {
		t.Fatalf("default offload without backups: %v", err)
	}
	if c.OffloadAfter != 168*time.Hour || c.OffloadConcurrency != 4 {
		t.Fatalf("OffloadAfter = %v, OffloadConcurrency = %d", c.OffloadAfter, c.OffloadConcurrency)
	}
}

func TestOffloadAfterRequiresBackupURLWhenExplicit(t *testing.T) {
	if _, err := Load([]string{"--admin-token", tok, "--offload-after", "1h"}, envOf(nil)); err == nil {
		t.Fatal("--offload-after 1h without --backup-url accepted")
	}
	if _, err := Load([]string{"--admin-token", tok}, envOf(map[string]string{"SQLITE_SERVER_OFFLOAD_AFTER": "1h"})); err == nil {
		t.Fatal("SQLITE_SERVER_OFFLOAD_AFTER=1h without --backup-url accepted")
	}
	c, err := Load([]string{"--admin-token", tok, "--offload-after", "0"}, envOf(nil))
	if err != nil || c.OffloadAfter != 0 {
		t.Fatalf("--offload-after 0 without --backup-url: %v, %v", c.OffloadAfter, err)
	}
	c, err = Load([]string{"--admin-token", tok, "--node-id", "n1", "--backup-url", "file:///b", "--offload-after", "1h", "--offload-concurrency", "2"}, envOf(nil))
	if err != nil || c.OffloadAfter != time.Hour || c.OffloadConcurrency != 2 {
		t.Fatalf("with --backup-url: %+v, %v", c, err)
	}
	c, err = Load([]string{"--admin-token", tok}, envOf(map[string]string{
		"SQLITE_SERVER_BACKUP_URL":          "file:///b",
		"SQLITE_SERVER_NODE_ID":             "n1",
		"SQLITE_SERVER_OFFLOAD_AFTER":       "2h",
		"SQLITE_SERVER_OFFLOAD_CONCURRENCY": "8",
	}))
	if err != nil || c.OffloadAfter != 2*time.Hour || c.OffloadConcurrency != 8 {
		t.Fatalf("env: %+v, %v", c, err)
	}
}

func TestOffloadRejectsBadValues(t *testing.T) {
	for _, args := range [][]string{
		{"--node-id", "n1", "--backup-url", "file:///b", "--offload-after", "-1s"},
		{"--offload-concurrency", "0"},
	} {
		if _, err := Load(append([]string{"--admin-token", tok}, args...), envOf(nil)); err == nil {
			t.Fatalf("%v accepted", args)
		}
	}
}

func TestColdStartFlags(t *testing.T) {
	c, err := Load([]string{"--admin-token", tok}, envOf(nil))
	if err != nil {
		t.Fatal(err)
	}
	if c.ColdStartTimeout != 10*time.Second || c.RestoreDownloadConcurrency != 8 {
		t.Fatalf("ColdStartTimeout = %v, RestoreDownloadConcurrency = %d", c.ColdStartTimeout, c.RestoreDownloadConcurrency)
	}
	c, err = Load([]string{"--admin-token", tok, "--cold-start-timeout", "5s", "--restore-download-concurrency", "3"}, envOf(nil))
	if err != nil || c.ColdStartTimeout != 5*time.Second || c.RestoreDownloadConcurrency != 3 {
		t.Fatalf("flags: %+v, %v", c, err)
	}
	c, err = Load([]string{"--admin-token", tok}, envOf(map[string]string{
		"SQLITE_SERVER_COLD_START_TIMEOUT":           "7s",
		"SQLITE_SERVER_RESTORE_DOWNLOAD_CONCURRENCY": "16",
	}))
	if err != nil || c.ColdStartTimeout != 7*time.Second || c.RestoreDownloadConcurrency != 16 {
		t.Fatalf("env: %+v, %v", c, err)
	}
	for _, args := range [][]string{
		{"--cold-start-timeout", "0"},
		{"--cold-start-timeout", "-1s"},
		{"--restore-download-concurrency", "0"},
		{"--restore-download-concurrency", "-2"},
	} {
		if _, err := Load(append([]string{"--admin-token", tok}, args...), envOf(nil)); err == nil {
			t.Fatalf("%v accepted", args)
		}
	}
}

func TestNodeID(t *testing.T) {
	if _, err := Load([]string{"--admin-token", tok, "--backup-url", "file:///b"}, envOf(nil)); err == nil || !strings.Contains(err.Error(), "node-id") {
		t.Fatalf("backups without node-id: err = %v", err)
	}
	c, err := Load([]string{"--admin-token", tok}, envOf(nil))
	if err != nil || c.NodeID != "" {
		t.Fatalf("no backups, no node-id: %q, %v", c.NodeID, err)
	}
	c, err = Load([]string{"--admin-token", tok, "--backup-url", "file:///b"}, envOf(map[string]string{"SQLITE_SERVER_NODE_ID": "node-1"}))
	if err != nil || c.NodeID != "node-1" {
		t.Fatalf("node-id from env: %q, %v", c.NodeID, err)
	}
	c, err = Load([]string{"--admin-token", tok, "--node-id", "n2"}, envOf(map[string]string{"SQLITE_SERVER_NODE_ID": "node-1"}))
	if err != nil || c.NodeID != "n2" {
		t.Fatalf("flag over env: %q, %v", c.NodeID, err)
	}
	for _, bad := range []string{"-a", "A", "a_b", "a/b", "a.b", "a b", strings.Repeat("a", 64)} {
		if _, err := Load([]string{"--admin-token", tok, "--node-id", bad}, envOf(nil)); err == nil {
			t.Errorf("node-id %q accepted", bad)
		}
	}
	if _, err := Load([]string{"--admin-token", tok, "--node-id", strings.Repeat("a", 63)}, envOf(nil)); err != nil {
		t.Errorf("63-character node-id rejected: %v", err)
	}
}

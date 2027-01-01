package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/config"
	"github.com/MunifTanjim/sqlite-server/internal/engine/capi"
	"github.com/MunifTanjim/sqlite-server/internal/logging"
)

// recoverNode rebuilds an empty data directory from a backup bucket.
func recoverNode(args []string) error {
	fs := flag.NewFlagSet("recover", flag.ContinueOnError)
	url := fs.String("backup-url", "", "backup bucket URL (required)")
	nodeID := fs.String("node-id", "", "id of the node whose meta backup is restored (required)")
	dataDir := fs.String("data-dir", "", "data directory to rebuild; it must not hold a meta.db (required)")
	lib := fs.String("engine-lib", "", "path of the engine library (default lib/<os>_<arch>/ for the sqlite engine)")
	retention := fs.Duration("deleted-retention", config.DefaultDeletedRetention, "restore databases deleted within this long")
	logFormat := fs.String("log-format", envOr("SQLITE_SERVER_LOG_FORMAT", config.DefaultLogFormat), `log format: "text" or "json"`)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("recover: unexpected argument %q", fs.Arg(0))
	}
	if *url == "" || *dataDir == "" {
		return fmt.Errorf("recover: --backup-url and --data-dir are required")
	}
	if !config.ValidNodeID(*nodeID) {
		return fmt.Errorf("recover: --node-id is required and must match the node id format, got %q", *nodeID)
	}
	if *retention <= 0 {
		return fmt.Errorf("recover: --deleted-retention must be positive, got %s", *retention)
	}
	if *lib == "" {
		*lib = capi.DefaultLibPath(capi.ProfileSQLite)
	}
	logger, err := logging.New(*logFormat, os.Stderr)
	if err != nil {
		return fmt.Errorf("recover: --log-format: %w", err)
	}
	slog.SetDefault(logger)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	l, err := capi.Load(*lib, capi.ProfileSQLite)
	if err != nil {
		return fmt.Errorf("recover: load engine library %w (build it with %q)", err, "make engine")
	}
	st, err := backup.OpenStore(ctx, *url, 0)
	if err != nil {
		return fmt.Errorf("recover: %w", err)
	}
	defer st.Close()

	rep, err := backup.Recover(ctx, backup.RecoverOptions{
		Store:            st,
		Engine:           capi.New(l),
		NodeID:           *nodeID,
		DataDir:          *dataDir,
		DeletedRetention: *retention,
		Now:              time.Now,
	})
	fmt.Printf("restored: %d\n", len(rep.Restored))
	for _, id := range rep.Restored {
		fmt.Println("  " + id)
	}
	fmt.Printf("skipped: %d\n", len(rep.Skipped))
	for _, id := range rep.Skipped {
		fmt.Println("  " + id)
	}
	fmt.Printf("reconciled from manifests: %d\n", rep.Reconciled)
	return err
}

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

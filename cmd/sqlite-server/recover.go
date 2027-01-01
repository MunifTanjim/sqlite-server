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
	"github.com/MunifTanjim/sqlite-server/internal/logging"
)

// recoverNode rebuilds the meta database of a node in an empty data
// directory from a backup bucket, marking the node's databases offloaded.
func recoverNode(args []string) error {
	fs := flag.NewFlagSet("recover", flag.ContinueOnError)
	url := fs.String("backup-url", "", "backup bucket URL (required)")
	nodeID := fs.String("node-id", "", "id of the node to recover; its old VM must be confirmed terminated (required)")
	dataDir := fs.String("data-dir", "", "data directory to rebuild; it must not hold a meta.db (required)")
	retention := fs.Duration("deleted-retention", config.DefaultDeletedRetention, "recover databases deleted within this long")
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
	logger, err := logging.New(*logFormat, os.Stderr)
	if err != nil {
		return fmt.Errorf("recover: --log-format: %w", err)
	}
	slog.SetDefault(logger)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	st, err := backup.OpenStore(ctx, *url, 0)
	if err != nil {
		return fmt.Errorf("recover: %w", err)
	}
	defer st.Close()

	rep, err := backup.Recover(ctx, backup.RecoverOptions{
		Store:            st,
		NodeID:           *nodeID,
		DataDir:          *dataDir,
		DeletedRetention: *retention,
		Now:              time.Now,
	})
	if err != nil {
		// Recover removed any meta database it created, so it can run again.
		return err
	}
	for _, l := range []struct {
		name string
		ids  []string
	}{{"offloaded", rep.Offloaded}, {"added from manifests", rep.Added}, {"released", rep.Released}, {"skipped", rep.Skipped}} {
		fmt.Printf("%s: %d\n", l.name, len(l.ids))
		for _, id := range l.ids {
			fmt.Println("  " + id)
		}
	}
	fmt.Printf("reconciled from manifests: %d\n", rep.Reconciled)
	return nil
}

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/MunifTanjim/sqlite-server/internal/auth"
	"github.com/MunifTanjim/sqlite-server/internal/config"
	"github.com/MunifTanjim/sqlite-server/internal/logging"
	"github.com/MunifTanjim/sqlite-server/internal/server"
	"github.com/MunifTanjim/sqlite-server/internal/version"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "sqlite-server:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	cmd := "serve"
	if len(args) > 0 && len(args[0]) > 0 && args[0][0] != '-' {
		cmd, args = args[0], args[1:]
	}
	switch cmd {
	case "serve":
		return serve(args)
	case "token-key":
		return tokenKey(args)
	case "bench-restore":
		return benchRestoreCmd(args)
	case "recover":
		return recoverNode(args)
	case "version":
		fmt.Println("sqlite-server", version.Version)
		return nil
	default:
		return fmt.Errorf("unknown command %q (want serve, token-key, recover, bench-restore or version)", cmd)
	}
}

func serve(args []string) error {
	cfg, err := config.Load(args, os.Getenv)
	if err != nil {
		return err
	}
	logger, err := logging.New(cfg.LogFormat, os.Stderr)
	if err != nil {
		return err
	}
	slog.SetDefault(logger)
	s, err := server.New(cfg)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return s.Run(ctx)
}

func tokenKey(args []string) error {
	fs := flag.NewFlagSet("token-key", flag.ContinueOnError)
	path := fs.String("key-file", "", "path of the key file to create (required)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *path == "" {
		return fmt.Errorf("token-key: --key-file is required")
	}
	k, err := auth.GenerateKey()
	if err != nil {
		return err
	}
	if err := auth.WritePrivateKey(*path, k); err != nil {
		return fmt.Errorf("token-key: %w", err)
	}
	fmt.Fprintln(os.Stderr, "wrote", *path)
	return nil
}

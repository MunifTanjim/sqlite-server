// Package config loads server settings from flags and environment variables.
package config

import (
	"errors"
	"flag"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const minAdminTokenLen = 32

type Config struct {
	Listen           string
	AdminListen      string
	DataDir          string
	BaseDomain       string
	AdminToken       string
	KeyFile          string
	IdleTimeout      time.Duration
	StreamTimeout    time.Duration
	ShutdownTimeout  time.Duration
	MaxRequestBytes  int64
	MaxResponseBytes int
}

const defaultMaxBytes = 10 << 20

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
		ShutdownTimeout:  15 * time.Second,
		MaxRequestBytes:  defaultMaxBytes,
		MaxResponseBytes: defaultMaxBytes,
	}
	fs := flag.NewFlagSet("sqlite-server", flag.ContinueOnError)
	fs.StringVar(&c.Listen, "listen", c.Listen, "client listen address")
	fs.StringVar(&c.AdminListen, "admin-listen", c.AdminListen, "admin listen address")
	fs.StringVar(&c.DataDir, "data-dir", c.DataDir, "data directory")
	fs.StringVar(&c.BaseDomain, "base-domain", "", "base domain for <id>.<base-domain> addressing")
	fs.StringVar(&c.AdminToken, "admin-token", "", "admin API token (at least 32 characters)")
	fs.StringVar(&c.KeyFile, "key-file", "", "token signing key file (default <data-dir>/token-key.pem)")
	fs.DurationVar(&c.IdleTimeout, "idle-timeout", c.IdleTimeout, "idle time before a database is closed")
	fs.DurationVar(&c.StreamTimeout, "stream-timeout", c.StreamTimeout, "idle time before a stream expires")
	fs.DurationVar(&c.ShutdownTimeout, "shutdown-timeout", c.ShutdownTimeout, "graceful shutdown timeout")
	fs.Int64Var(&c.MaxRequestBytes, "max-request-bytes", c.MaxRequestBytes, "maximum request body size")
	fs.IntVar(&c.MaxResponseBytes, "max-response-bytes", c.MaxResponseBytes, "maximum pipeline response size")

	// Apply env values as defaults, so explicit flags override them.
	var envErr error
	fs.VisitAll(func(f *flag.Flag) {
		name := "SQLITE_SERVER_" + strings.ToUpper(strings.ReplaceAll(f.Name, "-", "_"))
		if v := env(name); v != "" {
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
	if c.KeyFile == "" {
		c.KeyFile = filepath.Join(c.DataDir, "token-key.pem")
	}
	if len(c.AdminToken) < minAdminTokenLen {
		return Config{}, errors.New("config: admin token is required and must be at least " + strconv.Itoa(minAdminTokenLen) + " characters")
	}
	return c, nil
}

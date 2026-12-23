// Package logging builds the server's slog logger.
package logging

import (
	"fmt"
	"io"
	"log/slog"
)

// New returns a logger writing to w in the given format: "text" or "json".
// JSON records use the keys severity, message and time.
func New(format string, w io.Writer) (*slog.Logger, error) {
	switch format {
	case "text":
		return slog.New(slog.NewTextHandler(w, nil)), nil
	case "json":
		return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{ReplaceAttr: replaceAttr})), nil
	default:
		return nil, fmt.Errorf(`log format must be "text" or "json", got %q`, format)
	}
}

func replaceAttr(groups []string, a slog.Attr) slog.Attr {
	if len(groups) > 0 {
		return a
	}
	switch a.Key {
	case slog.LevelKey:
		a.Key = "severity"
		if l, ok := a.Value.Any().(slog.Level); ok {
			switch {
			case l >= slog.LevelError:
				a.Value = slog.StringValue("ERROR")
			case l >= slog.LevelWarn:
				a.Value = slog.StringValue("WARNING")
			case l >= slog.LevelInfo:
				a.Value = slog.StringValue("INFO")
			default:
				a.Value = slog.StringValue("DEBUG")
			}
		}
	case slog.MessageKey:
		a.Key = "message"
	}
	return a
}

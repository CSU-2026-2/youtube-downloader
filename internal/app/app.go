// Package app — общая обвязка процессов: логгер и контекст, отменяемый по SIGTERM.
package app

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"ytmp3/internal/config"
)

// Logger — JSON-логи в stdout, уровень из LOG_LEVEL.
func Logger(service string) *slog.Logger {
	var lvl slog.Level
	_ = lvl.UnmarshalText([]byte(config.String("LOG_LEVEL", "info")))
	h := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl})
	l := slog.New(h).With("service", service)
	slog.SetDefault(l)
	return l
}

// SignalContext отменяется при SIGINT/SIGTERM
func SignalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

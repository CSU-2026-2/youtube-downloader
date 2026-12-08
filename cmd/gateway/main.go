package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/sony/gobreaker/v2"

	"ytmp3/internal/app"
	"ytmp3/internal/config"
	"ytmp3/internal/gateway"
	"ytmp3/internal/httpx"
)

func main() {
	log := app.Logger("gateway")
	if err := run(log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := app.SignalContext()
	defer stop()

	secret, err := config.Required("JWT_SECRET")
	if err != nil {
		return err
	}
	auth, err := gateway.NewAuth(secret, config.Duration("TOKEN_TTL", 7*24*time.Hour))
	if err != nil {
		return err
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	metrics := gateway.NewMetrics(reg)

	jobs, err := gateway.Dial(gateway.ClientConfig{
		Addr:           config.String("JOBS_ADDR", "localhost:9090"),
		AttemptTimeout: config.Duration("JOBS_TIMEOUT", 3*time.Second),
		Attempts:       config.Int("JOBS_ATTEMPTS", 3),
		BreakerTimeout: config.Duration("BREAKER_OPEN_TIMEOUT", 15*time.Second),
	}, log, func(s gobreaker.State) { metrics.SetBreakerState(int(s)) })
	if err != nil {
		return err
	}
	defer jobs.Close()

	var health httpx.Health
	mux := http.NewServeMux()
	health.Register(mux)
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	gateway.NewAPI(jobs, auth, log).Register(mux,
		gateway.NewIPLimiter(config.Float("RATE_LIMIT_RPS", 1), config.Int("RATE_LIMIT_BURST", 10)))
	gateway.RegisterWeb(mux)

	srv := &http.Server{
		Addr:              config.String("HTTP_ADDR", ":8080"),
		Handler:           gateway.Middleware(mux, metrics, log),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	health.SetReady(true)
	log.Info("gateway ready", "addr", srv.Addr)

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}

	log.Info("shutting down")
	health.SetReady(false)
	time.Sleep(config.Duration("SHUTDOWN_DELAY", 3*time.Second))
	sctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

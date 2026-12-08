package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/segmentio/kafka-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"

	jobsv1 "ytmp3/gen/jobs/v1"
	"ytmp3/internal/app"
	"ytmp3/internal/config"
	"ytmp3/internal/events"
	"ytmp3/internal/jobs"
	"ytmp3/internal/kafkax"
	"ytmp3/internal/retry"
	"ytmp3/internal/s3x"
)

const livenessService = "liveness"

func main() {
	log := app.Logger("jobs")
	if err := run(log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := app.SignalContext()
	defer stop()

	var (
		grpcAddr   = config.String("GRPC_ADDR", ":9090")
		brokers    = config.List("KAFKA_BROKERS", "localhost:9092")
		partitions = config.Int("KAFKA_PARTITIONS", 3)
		replicas   = config.Int("KAFKA_REPLICATION_FACTOR", 1)
		group      = config.String("KAFKA_GROUP", "jobs")
		presignTTL = config.Duration("PRESIGN_TTL", 15*time.Minute)
	)
	s3cfg, err := s3x.ConfigFromEnv()
	if err != nil {
		return err
	}
	s3c, err := s3x.New(s3cfg)
	if err != nil {
		return err
	}
	store := jobs.NewS3Store(s3c)

	var ready atomic.Bool
	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		return err
	}
	hs := health.NewServer()
	hs.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
	hs.SetServingStatus(livenessService, healthpb.HealthCheckResponse_SERVING)

	srv := grpc.NewServer(
		grpc.ChainUnaryInterceptor(recoverInterceptor(log), readyInterceptor(&ready), logInterceptor(log)),
		grpc.KeepaliveParams(keepalive.ServerParameters{MaxConnectionAge: 5 * time.Minute}),
	)
	healthpb.RegisterHealthServer(srv, hs)
	reflection.Register(srv)

	writer := kafkax.NewWriter(brokers, events.TopicDownloadRequested)
	defer writer.Close()
	svc := jobs.NewService(store, jobs.NewKafkaPublisher(writer), log, presignTTL)
	jobsv1.RegisterJobServiceServer(srv, jobs.NewGRPCServer(svc, log))

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(lis) }()
	log.Info("grpc listening", "addr", grpcAddr)

	if err := retry.Do(ctx, retry.Policy{Attempts: 30, Base: time.Second, Max: 10 * time.Second}, func(ctx context.Context) error {
		pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		err := store.Ping(pctx)
		if err != nil {
			log.Warn("s3 not ready", "err", err)
		}
		return err
	}); err != nil {
		return err
	}
	topic := func(name string) kafka.TopicConfig {
		return kafka.TopicConfig{Topic: name, NumPartitions: partitions, ReplicationFactor: replicas}
	}
	if err := kafkax.EnsureTopics(ctx, brokers, topic(events.TopicDownloadRequested), topic(events.TopicDownloadStatus)); err != nil {
		return err
	}

	var wg sync.WaitGroup
	reader := kafkax.NewReader(brokers, events.TopicDownloadStatus, group)
	wg.Add(2)
	go func() {
		defer wg.Done()
		_ = kafkax.Consume(ctx, reader, svc.StatusHandler(), log)
	}()
	go func() {
		defer wg.Done()
		watchReadiness(ctx, store, hs, log)
	}()

	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	ready.Store(true)
	log.Info("jobs service ready")

	select {
	case <-ctx.Done():
	case err := <-serveErr:
		return err
	}

	log.Info("shutting down")
	hs.Shutdown()
	time.Sleep(config.Duration("SHUTDOWN_DELAY", 3*time.Second))
	done := make(chan struct{})
	go func() { srv.GracefulStop(); close(done) }()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		srv.Stop()
	}
	wg.Wait()
	return errors.Join(reader.Close())
}

func watchReadiness(ctx context.Context, store jobs.Store, hs *health.Server, log *slog.Logger) {
	t := time.NewTicker(15 * time.Second)
	defer t.Stop()
	fails := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := store.Ping(pctx)
		cancel()
		switch {
		case err == nil && fails >= 3:
			log.Info("s3 recovered, ready again")
			hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
			fails = 0
		case err == nil:
			fails = 0
		case ctx.Err() == nil:
			fails++
			log.Warn("s3 ping failed", "fails", fails, "err", err)
			if fails == 3 {
				hs.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
			}
		}
	}
}

func readyInterceptor(ready *atomic.Bool) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		if !ready.Load() && strings.HasPrefix(info.FullMethod, "/jobs.v1.") {
			return nil, status.Error(codes.Unavailable, "service is starting")
		}
		return h(ctx, req)
	}
}

func recoverInterceptor(log *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if r := recover(); r != nil {
				log.Error("panic", "method", info.FullMethod, "panic", r, "stack", string(debug.Stack()))
				err = status.Error(codes.Internal, "internal error")
			}
		}()
		return h(ctx, req)
	}
}

func logInterceptor(log *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := h(ctx, req)
		if info.FullMethod != healthpb.Health_Check_FullMethodName {
			log.Debug("grpc", "method", info.FullMethod, "code", status.Code(err).String(), "dur", time.Since(start))
		}
		return resp, err
	}
}

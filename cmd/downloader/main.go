package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"

	"ytmp3/internal/app"
	"ytmp3/internal/config"
	"ytmp3/internal/downloader"
	"ytmp3/internal/events"
	"ytmp3/internal/httpx"
	"ytmp3/internal/kafkax"
	"ytmp3/internal/retry"
	"ytmp3/internal/s3x"
)

func main() {
	log := app.Logger("downloader")
	if err := run(log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := app.SignalContext()
	defer stop()

	hostname, _ := os.Hostname()
	var (
		httpAddr   = config.String("HTTP_ADDR", ":8081")
		brokers    = config.List("KAFKA_BROKERS", "localhost:9092")
		partitions = config.Int("KAFKA_PARTITIONS", 3)
		replicas   = config.Int("KAFKA_REPLICATION_FACTOR", 1)
		group      = config.String("KAFKA_GROUP", "downloader")
		cfg        = downloader.Config{
			WorkDir:        config.String("WORK_DIR", os.TempDir()),
			JobTimeout:     config.Duration("JOB_TIMEOUT", 10*time.Minute),
			MaxDuration:    config.Duration("MAX_VIDEO_DURATION", 30*time.Minute),
			ProgressPeriod: config.Duration("PROGRESS_PERIOD", 2*time.Second),
			WorkerName:     config.String("POD_NAME", hostname),
		}
		ytdlp = &downloader.YTDLP{
			Bin:         config.String("YTDLP_BIN", "yt-dlp"),
			FFmpeg:      config.String("FFMPEG_LOCATION", ""),
			CookiesFile: config.String("YTDLP_COOKIES_FILE", ""),
			Proxy:       config.String("YTDLP_PROXY", ""),
			Threads:     config.Int("FFMPEG_THREADS", 1),
		}
	)

	s3cfg, err := s3x.ConfigFromEnv()
	if err != nil {
		return err
	}
	s3c, err := s3x.New(s3cfg)
	if err != nil {
		return err
	}

	var health httpx.Health
	mux := http.NewServeMux()
	health.Register(mux)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := httpx.Serve(ctx, httpAddr, mux, log); err != nil {
			log.Error("http server", "err", err)
			stop()
		}
	}()

	if err := retry.Do(ctx, retry.Policy{Attempts: 30, Base: time.Second, Max: 10 * time.Second}, func(ctx context.Context) error {
		pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		err := s3c.Ping(pctx)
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

	writer := kafkax.NewWriter(brokers, events.TopicDownloadStatus)
	defer writer.Close()
	reader := kafkax.NewReader(brokers, events.TopicDownloadRequested, group)
	defer reader.Close()

	w := downloader.NewWorker(cfg, ytdlp, s3c, &downloader.KafkaPublisher{W: writer}, log)
	health.SetReady(true)
	log.Info("downloader ready", "worker", cfg.WorkerName, "max_duration", cfg.MaxDuration.String())

	_ = kafkax.Consume(ctx, reader, w.Handler(), log)
	health.SetReady(false)
	log.Info("shutting down")
	wg.Wait()
	return nil
}

package downloader

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"

	"ytmp3/internal/events"
	"ytmp3/internal/retry"
	"ytmp3/internal/s3x"
	"ytmp3/internal/youtube"
)

type Store interface {
	Stat(ctx context.Context, key string) (*s3x.ObjectInfo, error) // s3x.ErrNotFound
	PutFile(ctx context.Context, key, path, contentType string, meta map[string]string) (int64, error)
}

type Publisher interface {
	PublishStatus(ctx context.Context, e events.DownloadStatus) error
}

type Config struct {
	WorkDir        string        // каталог для временных файлов (emptyDir)
	JobTimeout     time.Duration // максимум на одну задачу
	MaxDuration    time.Duration // ограничение длины ролика
	ProgressPeriod time.Duration // не чаще одного события прогресса за период
	WorkerName     string        // имя пода, попадает в события
}

type Worker struct {
	cfg  Config
	conv Converter
	st   Store
	pub  Publisher
	log  *slog.Logger
	now  func() time.Time
}

func NewWorker(cfg Config, conv Converter, st Store, pub Publisher, log *slog.Logger) *Worker {
	if cfg.ProgressPeriod <= 0 {
		cfg.ProgressPeriod = 2 * time.Second
	}
	return &Worker{cfg: cfg, conv: conv, st: st, pub: pub, log: log, now: time.Now}
}

func (w *Worker) Handler() func(ctx context.Context, m kafka.Message) error {
	return func(ctx context.Context, m kafka.Message) error {
		req, err := events.Decode[events.DownloadRequested](m.Value)
		if err != nil {
			return retry.Permanent(err)
		}
		return w.Process(ctx, req)
	}
}

func (w *Worker) Process(ctx context.Context, req events.DownloadRequested) error {
	log := w.log.With("job_id", req.JobID, "video_id", req.VideoID)

	videoID, err := youtube.ExtractVideoID(req.VideoID)
	if err != nil {
		return w.fail(ctx, req, "invalid video id")
	}
	bitrate, err := youtube.NormalizeBitrate(req.BitrateKbps)
	if err != nil {
		return w.fail(ctx, req, "unsupported bitrate")
	}
	url := youtube.CanonicalURL(videoID)

	if info, err := w.st.Stat(ctx, req.ObjectKey); err == nil {
		log.Info("object already exists, skipping conversion")
		dur, _ := strconv.Atoi(info.Meta["duration"])
		return w.publish(ctx, events.DownloadStatus{
			JobID: req.JobID, Type: events.StatusCompleted, ObjectKey: req.ObjectKey,
			SizeBytes: info.Size, Title: info.Meta["title"], DurationSec: dur,
		})
	} else if !errors.Is(err, s3x.ErrNotFound) {
		return fmt.Errorf("stat object: %w", err)
	}

	if err := w.publish(ctx, events.DownloadStatus{JobID: req.JobID, Type: events.StatusProcessing}); err != nil {
		return err
	}

	jobCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.cfg.JobTimeout)
	defer cancel()
	start := w.now()

	meta, err := w.conv.Probe(jobCtx, url)
	if err != nil {
		return w.convertFailed(ctx, req, log, err)
	}
	switch {
	case meta.IsLive:
		return w.fail(ctx, req, "live streams are not supported")
	case w.cfg.MaxDuration > 0 && time.Duration(meta.DurationSec)*time.Second > w.cfg.MaxDuration:
		return w.fail(ctx, req, fmt.Sprintf("video is too long (max %d minutes)", int(w.cfg.MaxDuration.Minutes())))
	}
	_ = w.publish(ctx, events.DownloadStatus{
		JobID: req.JobID, Type: events.StatusProgress, Progress: 1,
		Title: meta.Title, DurationSec: meta.DurationSec,
	})

	dir, err := os.MkdirTemp(w.cfg.WorkDir, "job-*")
	if err != nil {
		return fmt.Errorf("temp dir: %w", err)
	}
	defer os.RemoveAll(dir)

	path, err := w.conv.Convert(jobCtx, url, bitrate, dir, w.progressReporter(ctx, req.JobID))
	if err != nil {
		return w.convertFailed(ctx, req, log, err)
	}

	size, err := w.st.PutFile(jobCtx, req.ObjectKey, path, "audio/mpeg", map[string]string{
		"title":    meta.Title,
		"duration": strconv.Itoa(meta.DurationSec),
		"video-id": videoID,
	})
	if err != nil {
		return fmt.Errorf("upload: %w", err)
	}

	log.Info("conversion completed", "size", size, "took", w.now().Sub(start).Round(time.Millisecond).String())
	return w.publish(ctx, events.DownloadStatus{
		JobID: req.JobID, Type: events.StatusCompleted, ObjectKey: req.ObjectKey,
		SizeBytes: size, Title: meta.Title, DurationSec: meta.DurationSec,
	})
}

func (w *Worker) convertFailed(ctx context.Context, req events.DownloadRequested, log *slog.Logger, err error) error {
	if ue, ok := errors.AsType[*UserError](err); ok {
		log.Warn("conversion failed", "reason", ue.Msg, "detail", ue.Detail)
		return w.fail(ctx, req, ue.Msg)
	}
	return fmt.Errorf("convert: %w", err)
}

func (w *Worker) fail(ctx context.Context, req events.DownloadRequested, msg string) error {
	return w.publish(ctx, events.DownloadStatus{JobID: req.JobID, Type: events.StatusFailed, Error: msg})
}

func (w *Worker) publish(ctx context.Context, e events.DownloadStatus) error {
	e.Worker, e.At = w.cfg.WorkerName, w.now().UTC()
	pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if err := w.pub.PublishStatus(pctx, e); err != nil {
		return fmt.Errorf("publish %s: %w", e.Type, err)
	}
	return nil
}

func (w *Worker) progressReporter(ctx context.Context, jobID string) func(int) {
	var (
		mu       sync.Mutex
		lastSent = -1
		lastAt   time.Time
	)
	return func(p int) {
		mu.Lock()
		defer mu.Unlock()
		now := w.now()
		if p <= lastSent || (now.Sub(lastAt) < w.cfg.ProgressPeriod && p-lastSent < 25) {
			return
		}
		lastSent, lastAt = p, now
		if err := w.publish(ctx, events.DownloadStatus{JobID: jobID, Type: events.StatusProgress, Progress: p}); err != nil {
			w.log.Debug("progress publish failed", "job_id", jobID, "err", err)
		}
	}
}

type KafkaPublisher struct{ W *kafka.Writer }

func (p *KafkaPublisher) PublishStatus(ctx context.Context, e events.DownloadStatus) error {
	data, err := events.Encode(e)
	if err != nil {
		return err
	}
	return p.W.WriteMessages(ctx, kafka.Message{Key: []byte(e.JobID), Value: data})
}

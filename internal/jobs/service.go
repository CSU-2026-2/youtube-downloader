package jobs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"ytmp3/internal/events"
	"ytmp3/internal/youtube"
)

type Publisher interface {
	PublishDownloadRequested(ctx context.Context, e events.DownloadRequested) error
}

type Service struct {
	store      Store
	pub        Publisher
	log        *slog.Logger
	presignTTL time.Duration
	now        func() time.Time
	newID      func() string
}

func NewService(store Store, pub Publisher, log *slog.Logger, presignTTL time.Duration) *Service {
	return &Service{
		store:      store,
		pub:        pub,
		log:        log,
		presignTTL: presignTTL,
		now:        func() time.Time { return time.Now().UTC() },
		newID:      func() string { return uuid.NewString() },
	}
}

func invalid(msg string) error { return fmt.Errorf("%w: %s", ErrInvalidArgument, msg) }

func (s *Service) Create(ctx context.Context, owner, rawURL string, bitrate int) (*Job, error) {
	if !validOwner(owner) {
		return nil, invalid("owner")
	}
	videoID, err := youtube.ExtractVideoID(rawURL)
	if err != nil {
		return nil, invalid("url must be a YouTube video link")
	}
	if bitrate, err = youtube.NormalizeBitrate(bitrate); err != nil {
		return nil, invalid("bitrate must be one of 128, 192, 256, 320")
	}

	now := s.now()
	j := &Job{
		ID:          s.newID(),
		Owner:       owner,
		SourceURL:   youtube.CanonicalURL(videoID),
		VideoID:     videoID,
		BitrateKbps: bitrate,
		Status:      StatusQueued,
		ObjectKey:   events.ObjectKey(videoID, bitrate),
		CreatedAt:   now,
		UpdatedAt:   now,
	}

	cache, err := s.store.GetCache(ctx, videoID, bitrate)
	switch {
	case err == nil:
		j.Status, j.Progress, j.Cached = StatusCompleted, 100, true
		j.Title, j.DurationSec, j.SizeBytes, j.ObjectKey = cache.Title, cache.DurationSec, cache.SizeBytes, cache.ObjectKey
	case !errors.Is(err, ErrNotFound):
		s.log.Warn("cache lookup failed", "video_id", videoID, "err", err)
	}

	if err := s.store.PutJob(ctx, j); err != nil {
		return nil, fmt.Errorf("%w: save job: %v", ErrUnavailable, err)
	}
	if err := s.store.IndexOwner(ctx, j); err != nil {
		s.log.Warn("owner index failed", "job_id", j.ID, "err", err)
	}
	if j.Status == StatusCompleted {
		s.log.Info("job served from cache", "job_id", j.ID, "video_id", videoID)
		return j, nil
	}

	err = s.pub.PublishDownloadRequested(ctx, events.DownloadRequested{
		JobID:       j.ID,
		VideoID:     videoID,
		SourceURL:   j.SourceURL,
		BitrateKbps: bitrate,
		ObjectKey:   j.ObjectKey,
		RequestedAt: now,
	})
	if err != nil {
		j.Status, j.Error, j.UpdatedAt = StatusFailed, "queue is unavailable, try again later", s.now()
		if perr := s.store.PutJob(context.WithoutCancel(ctx), j); perr != nil {
			s.log.Warn("mark job failed", "job_id", j.ID, "err", perr)
		}
		return nil, fmt.Errorf("%w: publish: %v", ErrUnavailable, err)
	}
	s.log.Info("job queued", "job_id", j.ID, "video_id", videoID, "bitrate", bitrate)
	return j, nil
}

func (s *Service) Get(ctx context.Context, owner, id string) (*Job, error) {
	if !validOwner(owner) {
		return nil, invalid("owner")
	}
	if _, err := uuid.Parse(id); err != nil {
		return nil, ErrNotFound
	}
	j, err := s.store.GetJob(ctx, id)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	if j.Owner != owner {
		return nil, ErrNotFound
	}
	return j, nil
}

func (s *Service) List(ctx context.Context, owner string, limit int) ([]*Job, error) {
	if !validOwner(owner) {
		return nil, invalid("owner")
	}
	if limit <= 0 || limit > 50 {
		limit = 20
	}
	ids, err := s.store.ListOwnerJobIDs(ctx, owner, limit)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	out := make([]*Job, 0, len(ids))
	for _, id := range ids {
		j, err := s.Get(ctx, owner, id)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, nil
}

type DownloadLink struct {
	URL       string
	Filename  string
	ExpiresAt time.Time
}

func (s *Service) DownloadURL(ctx context.Context, owner, id string) (*DownloadLink, error) {
	j, err := s.Get(ctx, owner, id)
	if err != nil {
		return nil, err
	}
	if j.Status != StatusCompleted {
		return nil, ErrNotReady
	}
	name := Filename(j.Title, j.VideoID)
	u, err := s.store.PresignGet(ctx, j.ObjectKey, name, s.presignTTL)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	return &DownloadLink{URL: u, Filename: name, ExpiresAt: s.now().Add(s.presignTTL)}, nil
}

func (s *Service) ApplyStatus(ctx context.Context, e events.DownloadStatus) error {
	j, err := s.store.GetJob(ctx, e.JobID)
	if err != nil {
		return err
	}
	if j.Status.Terminal() {
		return nil
	}

	if e.Title != "" {
		j.Title = e.Title
	}
	if e.DurationSec > 0 {
		j.DurationSec = e.DurationSec
	}

	switch e.Type {
	case events.StatusProcessing:
		j.Status = StatusProcessing
	case events.StatusProgress:
		j.Status = StatusProcessing
		if e.Progress > j.Progress && e.Progress < 100 {
			j.Progress = e.Progress
		}
	case events.StatusCompleted:
		err := s.store.PutCache(ctx, &CacheEntry{
			VideoID: j.VideoID, BitrateKbps: j.BitrateKbps, ObjectKey: e.ObjectKey,
			Title: j.Title, DurationSec: j.DurationSec, SizeBytes: e.SizeBytes, CreatedAt: s.now(),
		})
		if err != nil {
			return fmt.Errorf("save cache: %w", err)
		}
		j.Status, j.Progress, j.ObjectKey, j.SizeBytes = StatusCompleted, 100, e.ObjectKey, e.SizeBytes
	case events.StatusFailed:
		j.Status, j.Error = StatusFailed, e.Error
	}
	j.UpdatedAt = s.now()

	if err := s.store.PutJob(ctx, j); err != nil {
		return fmt.Errorf("save job: %w", err)
	}
	if j.Status.Terminal() {
		s.log.Info("job finished", "job_id", j.ID, "status", j.Status, "worker", e.Worker, "error", j.Error)
	}
	return nil
}

package jobs

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"ytmp3/internal/s3x"
)

type Store interface {
	GetJob(ctx context.Context, id string) (*Job, error) // ErrNotFound
	PutJob(ctx context.Context, j *Job) error
	IndexOwner(ctx context.Context, j *Job) error
	ListOwnerJobIDs(ctx context.Context, owner string, limit int) ([]string, error)
	GetCache(ctx context.Context, videoID string, bitrate int) (*CacheEntry, error) // ErrNotFound
	PutCache(ctx context.Context, c *CacheEntry) error
	PresignGet(ctx context.Context, key, filename string, ttl time.Duration) (string, error)
	Ping(ctx context.Context) error
}

// S3Store раскладывает данные по ключам:
//
//	jobs/<id>.json                    состояние задачи
//	owners/<owner>/<rev-ts>_<id>      индекс задач пользователя (новые — первыми)
//	cache/<video>_<bitrate>.json      сведения о готовом mp3
type S3Store struct{ c *s3x.Client }

func NewS3Store(c *s3x.Client) *S3Store { return &S3Store{c: c} }

func jobKey(id string) string { return "jobs/" + id + ".json" }

func cacheKey(videoID string, bitrate int) string {
	return fmt.Sprintf("cache/%s_%d.json", videoID, bitrate)
}

func ownerIndexKey(owner string, created time.Time, id string) string {
	return fmt.Sprintf("owners/%s/%019d_%s", owner, math.MaxInt64-created.UnixNano(), id)
}

func (s *S3Store) GetJob(ctx context.Context, id string) (*Job, error) {
	var j Job
	if err := s.c.GetJSON(ctx, jobKey(id), &j); err != nil {
		if errors.Is(err, s3x.ErrNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return &j, nil
}

func (s *S3Store) PutJob(ctx context.Context, j *Job) error {
	return s.c.PutJSON(ctx, jobKey(j.ID), j)
}

func (s *S3Store) IndexOwner(ctx context.Context, j *Job) error {
	return s.c.PutBytes(ctx, ownerIndexKey(j.Owner, j.CreatedAt, j.ID), nil, "application/octet-stream")
}

func (s *S3Store) ListOwnerJobIDs(ctx context.Context, owner string, limit int) ([]string, error) {
	keys, err := s.c.ListKeys(ctx, "owners/"+owner+"/", limit)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(keys))
	for _, k := range keys {
		if i := strings.LastIndexByte(k, '_'); i >= 0 {
			ids = append(ids, k[i+1:])
		}
	}
	return ids, nil
}

func (s *S3Store) GetCache(ctx context.Context, videoID string, bitrate int) (*CacheEntry, error) {
	var c CacheEntry
	if err := s.c.GetJSON(ctx, cacheKey(videoID, bitrate), &c); err != nil {
		if errors.Is(err, s3x.ErrNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return &c, nil
}

func (s *S3Store) PutCache(ctx context.Context, c *CacheEntry) error {
	return s.c.PutJSON(ctx, cacheKey(c.VideoID, c.BitrateKbps), c)
}

func (s *S3Store) PresignGet(ctx context.Context, key, filename string, ttl time.Duration) (string, error) {
	return s.c.PresignGet(ctx, key, filename, ttl)
}

func (s *S3Store) Ping(ctx context.Context) error { return s.c.Ping(ctx) }

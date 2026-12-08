package jobs

import (
	"context"
	"errors"
	"fmt"

	"github.com/segmentio/kafka-go"

	"ytmp3/internal/events"
	"ytmp3/internal/retry"
)

// KafkaPublisher публикует команды в топик ytmp3.download.requested
type KafkaPublisher struct{ w *kafka.Writer }

func NewKafkaPublisher(w *kafka.Writer) *KafkaPublisher { return &KafkaPublisher{w: w} }

func (p *KafkaPublisher) PublishDownloadRequested(ctx context.Context, e events.DownloadRequested) error {
	data, err := events.Encode(e)
	if err != nil {
		return err
	}
	return p.w.WriteMessages(ctx, kafka.Message{Key: []byte(e.JobID), Value: data})
}

func (s *Service) StatusHandler() func(ctx context.Context, m kafka.Message) error {
	return func(ctx context.Context, m kafka.Message) error {
		e, err := events.Decode[events.DownloadStatus](m.Value)
		if err != nil {
			return retry.Permanent(err)
		}
		err = s.ApplyStatus(ctx, e)
		if errors.Is(err, ErrNotFound) {
			return retry.Permanent(fmt.Errorf("job %s: %w", e.JobID, err))
		}
		return err
	}
}

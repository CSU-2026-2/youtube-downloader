package kafkax

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"

	"ytmp3/internal/retry"
)

func EnsureTopics(ctx context.Context, brokers []string, topics ...kafka.TopicConfig) error {
	return retry.Do(ctx, retry.Policy{Attempts: 30, Base: time.Second, Max: 10 * time.Second}, func(ctx context.Context) error {
		conn, err := kafka.DialContext(ctx, "tcp", brokers[0])
		if err != nil {
			return fmt.Errorf("dial kafka: %w", err)
		}
		defer conn.Close()
		ctrl, err := conn.Controller()
		if err != nil {
			return fmt.Errorf("kafka controller: %w", err)
		}
		cc, err := kafka.DialContext(ctx, "tcp", net.JoinHostPort(ctrl.Host, strconv.Itoa(ctrl.Port)))
		if err != nil {
			return fmt.Errorf("dial kafka controller: %w", err)
		}
		defer cc.Close()
		if err := cc.CreateTopics(topics...); err != nil && !errors.Is(err, kafka.TopicAlreadyExists) {
			return fmt.Errorf("create topics: %w", err)
		}
		return nil
	})
}

func NewWriter(brokers []string, topic string) *kafka.Writer {
	return &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
		BatchTimeout: 10 * time.Millisecond,
		WriteTimeout: 10 * time.Second,
		MaxAttempts:  5,
	}
}

func NewReader(brokers []string, topic, group string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        group,
		MinBytes:       1,
		MaxBytes:       1 << 20,
		MaxWait:        time.Second,
		StartOffset:    kafka.FirstOffset,
		CommitInterval: 0, // синхронный commit
	})
}

type Handler func(ctx context.Context, m kafka.Message) error

func Consume(ctx context.Context, r *kafka.Reader, h Handler, log *slog.Logger) error {
	backoff := retry.Policy{Base: 500 * time.Millisecond, Max: 30 * time.Second}
	for {
		m, err := r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			log.Warn("kafka fetch failed", "err", err)
			if !sleep(ctx, backoff.Backoff(3)) {
				return nil
			}
			continue
		}

		err = retry.Do(ctx, backoff, func(ctx context.Context) error {
			err := h(ctx, m)
			if err != nil && !retry.IsPermanent(err) {
				log.Warn("message handling failed, will retry",
					"topic", m.Topic, "partition", m.Partition, "offset", m.Offset, "err", err)
			}
			return err
		})
		if err != nil && !retry.IsPermanent(err) {
			return nil
		}
		if err != nil {
			log.Error("skipping message", "topic", m.Topic, "partition", m.Partition,
				"offset", m.Offset, "key", string(m.Key), "err", err)
		}
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		if err := r.CommitMessages(cctx, m); err != nil {
			log.Warn("kafka commit failed", "err", err)
		}
		cancel()
		if ctx.Err() != nil {
			return nil
		}
	}
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

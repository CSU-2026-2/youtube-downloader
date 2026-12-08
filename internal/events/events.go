// Package events описывает контракт сообщений Kafka между сервисами.
//
// Поток:
//
//	jobs  --(TopicDownloadRequested)-->  downloader
//	downloader --(TopicDownloadStatus)--> jobs
//
// Ключ сообщения — JobID, поэтому все события одной задачи попадают
// в одну партицию и обрабатываются по порядку.
package events

import (
	"encoding/json"
	"fmt"
	"time"
)

const (
	TopicDownloadRequested = "ytmp3.download.requested"
	TopicDownloadStatus    = "ytmp3.download.status"
)

// DownloadRequested — команда воркеру: скачать ролик и сконвертировать в mp3.
type DownloadRequested struct {
	JobID       string `json:"job_id"`
	VideoID     string `json:"video_id"`
	SourceURL   string `json:"source_url"`
	BitrateKbps int    `json:"bitrate_kbps"`
	// ObjectKey — куда воркер должен положить mp3 (решает jobs, см. ObjectKey()).
	ObjectKey   string    `json:"object_key"`
	RequestedAt time.Time `json:"requested_at"`
}

// ObjectKey — ключ mp3 в S3. Один и тот же ролик с тем же битрейтом
// всегда лежит по одному ключу, это и есть кэш повторных запросов.
func ObjectKey(videoID string, bitrateKbps int) string {
	return fmt.Sprintf("mp3/%s_%d.mp3", videoID, bitrateKbps)
}

// StatusType — тип события о ходе обработки.
type StatusType string

const (
	StatusProcessing StatusType = "processing"
	StatusProgress   StatusType = "progress"
	StatusCompleted  StatusType = "completed"
	StatusFailed     StatusType = "failed"
)

// DownloadStatus — событие от воркера о состоянии задачи.
type DownloadStatus struct {
	JobID       string     `json:"job_id"`
	Type        StatusType `json:"type"`
	Progress    int        `json:"progress,omitempty"`
	Title       string     `json:"title,omitempty"`
	DurationSec int        `json:"duration_sec,omitempty"`
	ObjectKey   string     `json:"object_key,omitempty"`
	SizeBytes   int64      `json:"size_bytes,omitempty"`
	Error       string     `json:"error,omitempty"`
	Worker      string     `json:"worker,omitempty"`
	At          time.Time  `json:"at"`
}

func (e DownloadRequested) Validate() error {
	if e.JobID == "" || e.VideoID == "" || e.ObjectKey == "" {
		return fmt.Errorf("download requested: job_id, video_id and object_key are required")
	}
	return nil
}

func (e DownloadStatus) Validate() error {
	if e.JobID == "" {
		return fmt.Errorf("download status: job_id is required")
	}
	switch e.Type {
	case StatusProcessing, StatusProgress, StatusCompleted, StatusFailed:
	default:
		return fmt.Errorf("download status: unknown type %q", e.Type)
	}
	if e.Type == StatusCompleted && e.ObjectKey == "" {
		return fmt.Errorf("download status: object_key is required for completed")
	}
	return nil
}

// Encode сериализует событие в JSON.
func Encode(v any) ([]byte, error) { return json.Marshal(v) }

// Decode десериализует и валидирует событие.
func Decode[T interface{ Validate() error }](data []byte) (T, error) {
	var v T
	if err := json.Unmarshal(data, &v); err != nil {
		return v, fmt.Errorf("decode event: %w", err)
	}
	return v, v.Validate()
}

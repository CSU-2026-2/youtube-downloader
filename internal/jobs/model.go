package jobs

import (
	"errors"
	"regexp"
	"strings"
	"time"
	"unicode"
)

type Status string

const (
	StatusQueued     Status = "queued"
	StatusProcessing Status = "processing"
	StatusCompleted  Status = "completed"
	StatusFailed     Status = "failed"
)

func (s Status) Terminal() bool { return s == StatusCompleted || s == StatusFailed }

type Job struct {
	ID          string    `json:"id"`
	Owner       string    `json:"owner"`
	SourceURL   string    `json:"source_url"`
	VideoID     string    `json:"video_id"`
	BitrateKbps int       `json:"bitrate_kbps"`
	Status      Status    `json:"status"`
	Progress    int       `json:"progress"`
	Title       string    `json:"title,omitempty"`
	DurationSec int       `json:"duration_sec,omitempty"`
	SizeBytes   int64     `json:"size_bytes,omitempty"`
	ObjectKey   string    `json:"object_key"`
	Error       string    `json:"error,omitempty"`
	Cached      bool      `json:"cached,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type CacheEntry struct {
	VideoID     string    `json:"video_id"`
	BitrateKbps int       `json:"bitrate_kbps"`
	ObjectKey   string    `json:"object_key"`
	Title       string    `json:"title"`
	DurationSec int       `json:"duration_sec"`
	SizeBytes   int64     `json:"size_bytes"`
	CreatedAt   time.Time `json:"created_at"`
}

var (
	ErrNotFound        = errors.New("job not found")
	ErrInvalidArgument = errors.New("invalid argument")
	ErrNotReady        = errors.New("job is not completed")
	ErrUnavailable     = errors.New("service temporarily unavailable")
)

var ownerRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

func validOwner(o string) bool { return ownerRe.MatchString(o) }

func Filename(title, fallback string) string {
	clean := strings.Map(func(r rune) rune {
		switch {
		case unicode.IsLetter(r), unicode.IsDigit(r):
			return r
		case strings.ContainsRune(" -_.,()[]!&'+", r):
			return r
		default:
			return '_'
		}
	}, title)
	clean = strings.Trim(strings.Join(strings.Fields(clean), " "), " ._")
	if r := []rune(clean); len(r) > 100 {
		clean = strings.TrimSpace(string(r[:100]))
	}
	if clean == "" {
		clean = fallback
	}
	return clean + ".mp3"
}

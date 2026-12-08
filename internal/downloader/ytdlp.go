package downloader

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

type Meta struct {
	Title       string
	DurationSec int
	IsLive      bool
}

type Converter interface {
	Probe(ctx context.Context, url string) (*Meta, error)
	Convert(ctx context.Context, url string, bitrateKbps int, dir string, progress func(int)) (string, error)
}

type UserError struct {
	Msg    string // для пользователя
	Detail string // последняя строка ошибки yt-dlp — для логов
}

func (e *UserError) Error() string { return e.Msg }

func userErr(msg string) error { return &UserError{Msg: msg} }

type YTDLP struct {
	Bin         string // путь к yt-dlp
	FFmpeg      string // каталог или путь к ffmpeg, если не в PATH
	CookiesFile string // cookies.txt (YouTube часто требует их для IP дата-центров)
	Proxy       string
	Threads     int // потоки ffmpeg: не больше CPU limit контейнера
}

func (y *YTDLP) baseArgs(dir string) ([]string, error) {
	args := []string{
		"--no-playlist", "--no-warnings", "--no-cache-dir", "--no-mtime",
		"--socket-timeout", "30", "--retries", "3",
	}
	if y.FFmpeg != "" {
		args = append(args, "--ffmpeg-location", y.FFmpeg)
	}
	if y.Proxy != "" {
		args = append(args, "--proxy", y.Proxy)
	}
	if y.CookiesFile != "" {
		data, err := os.ReadFile(y.CookiesFile)
		if err != nil {
			return nil, fmt.Errorf("read cookies: %w", err)
		}
		tmp := filepath.Join(dir, "cookies.txt")
		if err := os.WriteFile(tmp, data, 0o600); err != nil {
			return nil, err
		}
		args = append(args, "--cookies", tmp)
	}
	return args, nil
}

func (y *YTDLP) bin() string {
	if y.Bin != "" {
		return y.Bin
	}
	return "yt-dlp"
}

func (y *YTDLP) Probe(ctx context.Context, url string) (*Meta, error) {
	dir, err := os.MkdirTemp("", "probe-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	args, err := y.baseArgs(dir)
	if err != nil {
		return nil, err
	}
	args = append(args, "--skip-download", "--dump-single-json", "--", url)

	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, y.bin(), args...)
	cmd.Stdout, cmd.Stderr = &stdout, &tailBuffer{max: 8 << 10, buf: &stderr}
	killGroupOnCancel(cmd)
	if err := cmd.Run(); err != nil {
		return nil, classify(ctx, err, stderr.String())
	}
	var info struct {
		Title      string  `json:"title"`
		Duration   float64 `json:"duration"`
		IsLive     bool    `json:"is_live"`
		LiveStatus string  `json:"live_status"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &info); err != nil {
		return nil, fmt.Errorf("parse yt-dlp json: %w", err)
	}
	return &Meta{
		Title:       info.Title,
		DurationSec: int(info.Duration + 0.5),
		IsLive:      info.IsLive || info.LiveStatus == "is_live" || info.LiveStatus == "is_upcoming",
	}, nil
}

const progressPrefix = "YTMP3PROG "

func (y *YTDLP) Convert(ctx context.Context, url string, bitrateKbps int, dir string, progress func(int)) (string, error) {
	args, err := y.baseArgs(dir)
	if err != nil {
		return "", err
	}
	threads := y.Threads
	if threads <= 0 {
		threads = 1
	}
	args = append(args,
		"-f", "bestaudio/best",
		"--extract-audio", "--audio-format", "mp3",
		"--audio-quality", fmt.Sprintf("%dK", bitrateKbps),
		"--embed-metadata",
		"--postprocessor-args", fmt.Sprintf("ExtractAudio+ffmpeg:-threads %d", threads),
		"--newline", "--progress",
		"--progress-template", "download:"+progressPrefix+"%(progress._percent_str)s",
		"-o", filepath.Join(dir, "audio.%(ext)s"),
		"--", url,
	)

	var stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, y.bin(), args...)
	cmd.Stderr = &tailBuffer{max: 8 << 10, buf: &stderr}
	killGroupOnCancel(cmd)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return "", err
	}
	if err := cmd.Start(); err != nil {
		return "", fmt.Errorf("start yt-dlp: %w", err)
	}
	scanProgress(stdout, progress)
	if err := cmd.Wait(); err != nil {
		return "", classify(ctx, err, stderr.String())
	}
	out := filepath.Join(dir, "audio.mp3")
	if _, err := os.Stat(out); err != nil {
		return "", fmt.Errorf("yt-dlp finished but mp3 not found: %w", err)
	}
	return out, nil
}

func scanProgress(r io.Reader, progress func(int)) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		if p, ok := parseProgress(sc.Text()); ok && progress != nil {
			progress(p * 90 / 100)
		}
	}
	_, _ = io.Copy(io.Discard, r)
}

func parseProgress(line string) (int, bool) {
	i := strings.Index(line, progressPrefix)
	if i < 0 {
		return 0, false
	}
	s := strings.TrimSuffix(strings.TrimSpace(line[i+len(progressPrefix):]), "%")
	f, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil || f < 0 {
		return 0, false
	}
	return min(int(f), 100), true
}

func classify(ctx context.Context, runErr error, stderr string) error {
	if ctx.Err() != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return userErr("processing took too long")
		}
		return ctx.Err()
	}
	if _, ok := errors.AsType[*exec.ExitError](runErr); !ok {
		return fmt.Errorf("run yt-dlp: %w", runErr)
	}
	e := classifyText(stderr)
	e.Detail = lastLine(stderr)
	return e
}

func lastLine(s string) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	l := strings.TrimSpace(lines[len(lines)-1])
	if len(l) > 300 {
		l = l[:300]
	}
	return l
}

func classifyText(stderr string) *UserError {
	userErr := func(msg string) *UserError { return &UserError{Msg: msg} }
	s := strings.ToLower(stderr)
	switch {
	case strings.Contains(s, "private video"):
		return userErr("video is private")
	case strings.Contains(s, "confirm your age"), strings.Contains(s, "age-restricted"):
		return userErr("video is age-restricted")
	case strings.Contains(s, "not a bot"), strings.Contains(s, "http error 429"):
		return userErr("YouTube is rate limiting the server, try again later")
	case strings.Contains(s, "available in your country"), strings.Contains(s, "geo restrict"),
		strings.Contains(s, "geo-restrict"), strings.Contains(s, "blocked it in your country"):
		return userErr("video is not available in the server's region")
	case strings.Contains(s, "members-only"), strings.Contains(s, "join this channel"):
		return userErr("video is for channel members only")
	case strings.Contains(s, "live event will begin"), strings.Contains(s, "premieres in"):
		return userErr("video has not been published yet")
	case strings.Contains(s, "video unavailable"), strings.Contains(s, "video is unavailable"), strings.Contains(s, "has been removed"),
		strings.Contains(s, "does not exist"), strings.Contains(s, "is not available"):
		return userErr("video is unavailable")
	}
	return userErr("failed to download video")
}

type tailBuffer struct {
	mu  sync.Mutex
	max int
	buf *bytes.Buffer
}

func (t *tailBuffer) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buf.Write(p)
	if extra := t.buf.Len() - t.max; extra > 0 {
		t.buf.Next(extra)
	}
	return len(p), nil
}

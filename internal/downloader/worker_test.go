package downloader

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"ytmp3/internal/events"
	"ytmp3/internal/retry"
	"ytmp3/internal/s3x"
)

const vid = "dQw4w9WgXcQ"

type fakeConv struct {
	meta       *Meta
	probeErr   error
	convertErr error
	calls      int
}

func (f *fakeConv) Probe(context.Context, string) (*Meta, error) {
	return f.meta, f.probeErr
}

func (f *fakeConv) Convert(_ context.Context, url string, _ int, dir string, progress func(int)) (string, error) {
	f.calls++
	if url != "https://www.youtube.com/watch?v="+vid {
		return "", errors.New("unexpected url " + url)
	}
	if f.convertErr != nil {
		return "", f.convertErr
	}
	for _, p := range []int{10, 50, 90} {
		progress(p)
	}
	path := filepath.Join(dir, "audio.mp3")
	return path, os.WriteFile(path, []byte("mp3data"), 0o600)
}

type fakeStore struct {
	mu      sync.Mutex
	objects map[string]s3x.ObjectInfo
	putErr  error
}

func (s *fakeStore) Stat(_ context.Context, key string) (*s3x.ObjectInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	o, ok := s.objects[key]
	if !ok {
		return nil, s3x.ErrNotFound
	}
	return &o, nil
}

func (s *fakeStore) PutFile(_ context.Context, key, path, _ string, meta map[string]string) (int64, error) {
	if s.putErr != nil {
		return 0, s.putErr
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[key] = s3x.ObjectInfo{Size: int64(len(data)), Meta: meta}
	return int64(len(data)), nil
}

type fakePub struct {
	mu  sync.Mutex
	evs []events.DownloadStatus
}

func (p *fakePub) PublishStatus(_ context.Context, e events.DownloadStatus) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.evs = append(p.evs, e)
	return nil
}

func (p *fakePub) last() events.DownloadStatus { return p.evs[len(p.evs)-1] }

func setup(t *testing.T, conv *fakeConv) (*Worker, *fakeStore, *fakePub) {
	st := &fakeStore{objects: map[string]s3x.ObjectInfo{}}
	pub := &fakePub{}
	w := NewWorker(Config{
		WorkDir: t.TempDir(), JobTimeout: time.Minute, MaxDuration: 30 * time.Minute,
		ProgressPeriod: time.Nanosecond, WorkerName: "w-1",
	}, conv, st, pub, slog.New(slog.NewTextHandler(io.Discard, nil)))
	return w, st, pub
}

func request() events.DownloadRequested {
	return events.DownloadRequested{
		JobID: "job-1", VideoID: vid, SourceURL: "https://evil.example/x",
		BitrateKbps: 192, ObjectKey: events.ObjectKey(vid, 192),
	}
}

var ctx = context.Background()

func TestProcessSuccess(t *testing.T) {
	conv := &fakeConv{meta: &Meta{Title: "Song", DurationSec: 200}}
	w, st, pub := setup(t, conv)
	if err := w.Process(ctx, request()); err != nil {
		t.Fatal(err)
	}
	if pub.evs[0].Type != events.StatusProcessing {
		t.Fatalf("first event must be processing, got %s", pub.evs[0].Type)
	}
	last := pub.last()
	if last.Type != events.StatusCompleted || last.SizeBytes != 7 || last.Title != "Song" || last.Worker != "w-1" {
		t.Fatalf("unexpected final event %+v", last)
	}
	var progress []int
	for _, e := range pub.evs {
		if e.Type == events.StatusProgress {
			progress = append(progress, e.Progress)
		}
	}
	if len(progress) < 3 {
		t.Fatalf("expected progress events, got %v", progress)
	}
	o := st.objects[events.ObjectKey(vid, 192)]
	if o.Meta["title"] != "Song" || o.Meta["duration"] != "200" {
		t.Fatalf("metadata not stored: %+v", o.Meta)
	}
	entries, _ := os.ReadDir(w.cfg.WorkDir)
	if len(entries) != 0 {
		t.Fatal("temp files must be removed")
	}
}

func TestProcessIdempotent(t *testing.T) {
	conv := &fakeConv{meta: &Meta{Title: "Song", DurationSec: 200}}
	w, st, pub := setup(t, conv)
	st.objects[events.ObjectKey(vid, 192)] = s3x.ObjectInfo{Size: 99, Meta: map[string]string{"title": "Cached", "duration": "12"}}
	if err := w.Process(ctx, request()); err != nil {
		t.Fatal(err)
	}
	if conv.calls != 0 {
		t.Fatal("existing object must not be converted again")
	}
	if e := pub.last(); e.Type != events.StatusCompleted || e.SizeBytes != 99 || e.Title != "Cached" || e.DurationSec != 12 {
		t.Fatalf("unexpected event %+v", e)
	}
}

func TestProcessUserErrors(t *testing.T) {
	cases := map[string]*fakeConv{
		"video is private":                   {probeErr: userErr("video is private")},
		"live streams are not supported":     {meta: &Meta{IsLive: true}},
		"video is too long (max 30 minutes)": {meta: &Meta{DurationSec: 3600}},
		"failed to download video":           {meta: &Meta{DurationSec: 10}, convertErr: userErr("failed to download video")},
	}
	for want, conv := range cases {
		w, _, pub := setup(t, conv)
		if err := w.Process(ctx, request()); err != nil {
			t.Fatalf("%s: user errors must not be retried, got %v", want, err)
		}
		if e := pub.last(); e.Type != events.StatusFailed || e.Error != want {
			t.Fatalf("want failed %q, got %+v", want, e)
		}
	}
}

func TestProcessInfraErrorsAreRetried(t *testing.T) {
	conv := &fakeConv{meta: &Meta{DurationSec: 10}}
	w, st, pub := setup(t, conv)
	st.putErr = errors.New("s3 down")
	if err := w.Process(ctx, request()); err == nil || retry.IsPermanent(err) {
		t.Fatalf("upload failure must be retryable, got %v", err)
	}
	if pub.last().Type == events.StatusFailed {
		t.Fatal("infra error must not fail the job")
	}

	conv2 := &fakeConv{probeErr: errors.New("exec: yt-dlp not found")}
	w2, _, _ := setup(t, conv2)
	if err := w2.Process(ctx, request()); err == nil {
		t.Fatal("environment error must be retryable")
	}
}

func TestHandlerRejectsBadMessages(t *testing.T) {
	w, _, pub := setup(t, &fakeConv{})
	if err := w.Handler()(ctx, kafka.Message{Value: []byte("{")}); !retry.IsPermanent(err) {
		t.Fatalf("want permanent error, got %v", err)
	}
	bad := request()
	bad.VideoID = "../../etc"
	data, _ := events.Encode(bad)
	if err := w.Handler()(ctx, kafka.Message{Value: data}); err != nil {
		t.Fatal(err)
	}
	if e := pub.last(); e.Type != events.StatusFailed {
		t.Fatalf("bad video id must fail the job, got %+v", e)
	}
}

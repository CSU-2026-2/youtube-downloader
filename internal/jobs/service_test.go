package jobs

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	jobsv1 "ytmp3/gen/jobs/v1"
	"ytmp3/internal/events"
	"ytmp3/internal/retry"
)

const (
	vid   = "dQw4w9WgXcQ"
	url   = "https://youtu.be/" + vid
	alice = "alice"
	bob   = "bob"
)

type memStore struct {
	mu      sync.Mutex
	jobs    map[string]Job
	owners  map[string][]string
	cache   map[string]CacheEntry
	failPut error
}

func newMemStore() *memStore {
	return &memStore{jobs: map[string]Job{}, owners: map[string][]string{}, cache: map[string]CacheEntry{}}
}

func (m *memStore) GetJob(_ context.Context, id string) (*Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	if !ok {
		return nil, ErrNotFound
	}
	return &j, nil
}

func (m *memStore) PutJob(_ context.Context, j *Job) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failPut != nil {
		return m.failPut
	}
	m.jobs[j.ID] = *j
	return nil
}

func (m *memStore) IndexOwner(_ context.Context, j *Job) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.owners[j.Owner] = append([]string{j.ID}, m.owners[j.Owner]...)
	return nil
}

func (m *memStore) ListOwnerJobIDs(_ context.Context, owner string, limit int) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ids := m.owners[owner]
	if len(ids) > limit {
		ids = ids[:limit]
	}
	return append([]string(nil), ids...), nil
}

func (m *memStore) GetCache(_ context.Context, v string, b int) (*CacheEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.cache[cacheKey(v, b)]
	if !ok {
		return nil, ErrNotFound
	}
	return &c, nil
}

func (m *memStore) PutCache(_ context.Context, c *CacheEntry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cache[cacheKey(c.VideoID, c.BitrateKbps)] = *c
	return nil
}

func (m *memStore) PresignGet(_ context.Context, key, filename string, _ time.Duration) (string, error) {
	return "https://s3.example/" + key + "?name=" + filename, nil
}

func (m *memStore) Ping(context.Context) error { return nil }

type fakePub struct {
	mu   sync.Mutex
	sent []events.DownloadRequested
	err  error
}

func (p *fakePub) PublishDownloadRequested(_ context.Context, e events.DownloadRequested) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return p.err
	}
	p.sent = append(p.sent, e)
	return nil
}

func newTestService() (*Service, *memStore, *fakePub) {
	st, pub := newMemStore(), &fakePub{}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	svc := NewService(st, pub, log, 15*time.Minute)
	t0 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	n := 0
	svc.now = func() time.Time { n++; return t0.Add(time.Duration(n) * time.Second) }
	return svc, st, pub
}

var ctx = context.Background()

func TestCreateQueuesAndPublishes(t *testing.T) {
	svc, st, pub := newTestService()
	j, err := svc.Create(ctx, alice, url, 0)
	if err != nil {
		t.Fatal(err)
	}
	if j.Status != StatusQueued || j.BitrateKbps != 320 || j.VideoID != vid {
		t.Fatalf("unexpected job: %+v", j)
	}
	if j.SourceURL != "https://www.youtube.com/watch?v="+vid {
		t.Fatalf("source url must be canonical, got %s", j.SourceURL)
	}
	if len(pub.sent) != 1 || pub.sent[0].JobID != j.ID || pub.sent[0].ObjectKey != "mp3/"+vid+"_320.mp3" {
		t.Fatalf("unexpected publish: %+v", pub.sent)
	}
	if _, err := st.GetJob(ctx, j.ID); err != nil {
		t.Fatal("job not stored")
	}
}

func TestCreateValidation(t *testing.T) {
	svc, _, pub := newTestService()
	cases := []struct {
		owner, url string
		bitrate    int
	}{
		{alice, "https://evil.com/x", 0},
		{alice, url, 64},
		{"", url, 0},
		{"../etc", url, 0},
	}
	for _, c := range cases {
		if _, err := svc.Create(ctx, c.owner, c.url, c.bitrate); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("Create(%q,%q,%d) err=%v; want ErrInvalidArgument", c.owner, c.url, c.bitrate, err)
		}
	}
	if len(pub.sent) != 0 {
		t.Fatal("invalid requests must not be published")
	}
}

func TestCreateFromCache(t *testing.T) {
	svc, st, pub := newTestService()
	_ = st.PutCache(ctx, &CacheEntry{VideoID: vid, BitrateKbps: 192, ObjectKey: "mp3/x.mp3", Title: "Song", SizeBytes: 42})
	j, err := svc.Create(ctx, alice, url, 192)
	if err != nil {
		t.Fatal(err)
	}
	if j.Status != StatusCompleted || !j.Cached || j.Title != "Song" || j.ObjectKey != "mp3/x.mp3" {
		t.Fatalf("expected cached job, got %+v", j)
	}
	if len(pub.sent) != 0 {
		t.Fatal("cached job must not be published")
	}
}

func TestCreatePublishFailure(t *testing.T) {
	svc, st, pub := newTestService()
	pub.err = errors.New("kafka down")
	_, err := svc.Create(ctx, alice, url, 0)
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("want ErrUnavailable, got %v", err)
	}
	for _, j := range st.jobs {
		if j.Status != StatusFailed {
			t.Fatalf("job must be marked failed, got %s", j.Status)
		}
	}
}

func TestGetOwnership(t *testing.T) {
	svc, _, _ := newTestService()
	j, _ := svc.Create(ctx, alice, url, 0)
	if _, err := svc.Get(ctx, alice, j.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Get(ctx, bob, j.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("foreign job must look like not found, got %v", err)
	}
	if _, err := svc.Get(ctx, alice, "not-a-uuid"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("bad id must be not found, got %v", err)
	}
}

func TestStatusLifecycle(t *testing.T) {
	svc, st, _ := newTestService()
	j, _ := svc.Create(ctx, alice, url, 256)

	steps := []events.DownloadStatus{
		{JobID: j.ID, Type: events.StatusProcessing, Title: "Never Gonna Give You Up", DurationSec: 213},
		{JobID: j.ID, Type: events.StatusProgress, Progress: 40},
		{JobID: j.ID, Type: events.StatusProgress, Progress: 30},
		{JobID: j.ID, Type: events.StatusCompleted, ObjectKey: j.ObjectKey, SizeBytes: 1000},
	}
	for i, e := range steps {
		if err := svc.ApplyStatus(ctx, e); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
		if i == 2 {
			got, _ := st.GetJob(ctx, j.ID)
			if got.Progress != 40 || got.Status != StatusProcessing {
				t.Fatalf("progress regressed: %+v", got)
			}
		}
	}
	got, _ := st.GetJob(ctx, j.ID)
	if got.Status != StatusCompleted || got.Progress != 100 || got.Title == "" || got.SizeBytes != 1000 {
		t.Fatalf("unexpected final job: %+v", got)
	}
	if c, err := st.GetCache(ctx, vid, 256); err != nil || c.Title != got.Title {
		t.Fatalf("cache not written: %+v %v", c, err)
	}

	before := *got
	_ = svc.ApplyStatus(ctx, events.DownloadStatus{JobID: j.ID, Type: events.StatusFailed, Error: "late"})
	_ = svc.ApplyStatus(ctx, events.DownloadStatus{JobID: j.ID, Type: events.StatusProcessing})
	after, _ := st.GetJob(ctx, j.ID)
	if *after != before {
		t.Fatalf("terminal job changed:\nbefore %+v\nafter  %+v", before, *after)
	}

	j2, _ := svc.Create(ctx, bob, "https://www.youtube.com/watch?v="+vid, 256)
	if !j2.Cached {
		t.Fatal("second request must hit cache")
	}
}

func TestDownloadURL(t *testing.T) {
	svc, _, _ := newTestService()
	j, _ := svc.Create(ctx, alice, url, 0)
	if _, err := svc.DownloadURL(ctx, alice, j.ID); !errors.Is(err, ErrNotReady) {
		t.Fatalf("want ErrNotReady, got %v", err)
	}
	_ = svc.ApplyStatus(ctx, events.DownloadStatus{JobID: j.ID, Type: events.StatusCompleted, ObjectKey: j.ObjectKey, Title: "A/B: test?"})
	l, err := svc.DownloadURL(ctx, alice, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	if l.Filename != "A_B_ test.mp3" {
		t.Fatalf("unexpected filename %q", l.Filename)
	}
	if _, err := svc.DownloadURL(ctx, bob, j.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("foreign download must be not found, got %v", err)
	}
}

func TestList(t *testing.T) {
	svc, _, _ := newTestService()
	var ids []string
	for i := 0; i < 3; i++ {
		j, _ := svc.Create(ctx, alice, url, 0)
		ids = append(ids, j.ID)
	}
	_, _ = svc.Create(ctx, bob, url, 0)
	list, err := svc.List(ctx, alice, 0)
	if err != nil || len(list) != 3 {
		t.Fatalf("list=%d err=%v", len(list), err)
	}
	if list[0].ID != ids[2] {
		t.Fatal("newest job must be first")
	}
	if !sort.SliceIsSorted(list, func(a, b int) bool { return list[a].CreatedAt.After(list[b].CreatedAt) }) {
		t.Fatal("list must be sorted newest first")
	}
}

func TestStatusHandler(t *testing.T) {
	svc, _, _ := newTestService()
	h := svc.StatusHandler()
	if err := h(ctx, kafka.Message{Value: []byte("garbage")}); !retry.IsPermanent(err) {
		t.Fatalf("bad message must be permanent error, got %v", err)
	}
	unknown, _ := events.Encode(events.DownloadStatus{JobID: "11111111-1111-1111-1111-111111111111", Type: events.StatusProcessing})
	if err := h(ctx, kafka.Message{Value: unknown}); !retry.IsPermanent(err) {
		t.Fatalf("unknown job must be permanent error, got %v", err)
	}
}

func TestGRPCErrorCodes(t *testing.T) {
	svc, st, _ := newTestService()
	g := NewGRPCServer(svc, svc.log)

	_, err := g.CreateJob(ctx, &jobsv1.CreateJobRequest{Owner: alice, SourceUrl: "nope"})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("want InvalidArgument, got %v", err)
	}
	j, err := g.CreateJob(ctx, &jobsv1.CreateJobRequest{Owner: alice, SourceUrl: url})
	if err != nil || j.Status != jobsv1.JobStatus_JOB_STATUS_QUEUED {
		t.Fatalf("create: %v %v", j, err)
	}
	if _, err := g.GetDownloadURL(ctx, &jobsv1.GetDownloadURLRequest{Owner: alice, Id: j.Id}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("want FailedPrecondition, got %v", err)
	}
	if _, err := g.GetJob(ctx, &jobsv1.GetJobRequest{Owner: bob, Id: j.Id}); status.Code(err) != codes.NotFound {
		t.Fatalf("want NotFound, got %v", err)
	}
	st.failPut = errors.New("s3 down")
	if _, err := g.CreateJob(ctx, &jobsv1.CreateJobRequest{Owner: alice, SourceUrl: url}); status.Code(err) != codes.Unavailable {
		t.Fatalf("want Unavailable, got %v", err)
	}
}

func TestFilename(t *testing.T) {
	cases := map[string]string{
		"Rick Astley - Never Gonna Give You Up": "Rick Astley - Never Gonna Give You Up.mp3",
		"Кино — Группа крови":                   "Кино _ Группа крови.mp3",
		"  ../../etc/passwd ":                   "etc_passwd.mp3",
		"":                                      "fallback.mp3",
		"\"quoted\"":                            "quoted.mp3",
	}
	for in, want := range cases {
		if got := Filename(in, "fallback"); got != want {
			t.Errorf("Filename(%q)=%q want %q", in, got, want)
		}
	}
}

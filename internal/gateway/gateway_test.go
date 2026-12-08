package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sony/gobreaker/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	jobsv1 "ytmp3/gen/jobs/v1"
)

const secret = "test-secret-test-secret-test-secret!"

var discard = slog.New(slog.NewTextHandler(io.Discard, nil))

func TestAuth(t *testing.T) {
	a, err := NewAuth(secret, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	tok, _, err := a.Issue("")
	if err != nil {
		t.Fatal(err)
	}
	sub, err := a.Verify(tok)
	if err != nil || len(sub) != 32 {
		t.Fatalf("sub=%q err=%v", sub, err)
	}
	renewed, _, _ := a.Issue(sub)
	if s, _ := a.Verify(renewed); s != sub {
		t.Fatal("renewed token must keep subject")
	}

	other, _ := NewAuth(strings.Repeat("x", 32), time.Hour)
	if _, err := other.Verify(tok); !errors.Is(err, ErrUnauthorized) {
		t.Fatal("token signed with another key must be rejected")
	}
	none := jwt.NewWithClaims(jwt.SigningMethodNone, jwt.RegisteredClaims{Subject: "x", Issuer: issuer,
		ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour))})
	ns, _ := none.SignedString(jwt.UnsafeAllowNoneSignatureType)
	if _, err := a.Verify(ns); err == nil {
		t.Fatal("alg=none must be rejected")
	}
	a.now = func() time.Time { return time.Now().Add(2 * time.Hour) }
	if _, err := a.Verify(tok); err == nil {
		t.Fatal("expired token must be rejected")
	}
	if _, err := NewAuth("short", time.Hour); err == nil {
		t.Fatal("short secret must be rejected")
	}
}

type fakeGRPC struct {
	jobsv1.JobServiceClient
	mu    sync.Mutex
	calls int
	errs  []error
	job   *jobsv1.Job
}

func (f *fakeGRPC) next() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if len(f.errs) == 0 {
		return nil
	}
	err := f.errs[0]
	f.errs = f.errs[1:]
	return err
}

func (f *fakeGRPC) GetJob(context.Context, *jobsv1.GetJobRequest, ...grpc.CallOption) (*jobsv1.Job, error) {
	if err := f.next(); err != nil {
		return nil, err
	}
	return f.job, nil
}

func (f *fakeGRPC) CreateJob(context.Context, *jobsv1.CreateJobRequest, ...grpc.CallOption) (*jobsv1.Job, error) {
	if err := f.next(); err != nil {
		return nil, err
	}
	return f.job, nil
}

func unavailable() error { return status.Error(codes.Unavailable, "down") }

func newClient(f *fakeGRPC) (*ResilientClient, *[]gobreaker.State) {
	var states []gobreaker.State
	c := NewResilientClient(f, ClientConfig{Attempts: 3, AttemptTimeout: time.Second, BreakerTimeout: 50 * time.Millisecond},
		discard, func(s gobreaker.State) { states = append(states, s) })
	c.backoff.Base, c.backoff.Max = time.Millisecond, time.Millisecond
	return c, &states
}

func TestClientRetriesTransientErrors(t *testing.T) {
	f := &fakeGRPC{errs: []error{unavailable(), unavailable()}, job: &jobsv1.Job{Id: "1", Status: jobsv1.JobStatus_JOB_STATUS_QUEUED}}
	c, _ := newClient(f)
	j, err := c.Get(context.Background(), "o", "1")
	if err != nil || j.Status != "queued" || f.calls != 3 {
		t.Fatalf("job=%+v err=%v calls=%d", j, err, f.calls)
	}
}

func TestClientDoesNotRetryBusinessErrors(t *testing.T) {
	f := &fakeGRPC{errs: []error{status.Error(codes.NotFound, "nope")}}
	c, _ := newClient(f)
	_, err := c.Get(context.Background(), "o", "1")
	if status.Code(err) != codes.NotFound || f.calls != 1 {
		t.Fatalf("err=%v calls=%d", err, f.calls)
	}
	for i := 0; i < 20; i++ {
		f.errs = []error{status.Error(codes.NotFound, "nope")}
		_, _ = c.Get(context.Background(), "o", "1")
	}
	if c.State() != gobreaker.StateClosed {
		t.Fatal("business errors must not open the breaker")
	}
}

func TestCreateRetriedAtMostOnce(t *testing.T) {
	f := &fakeGRPC{errs: []error{unavailable(), unavailable(), unavailable()}}
	c, _ := newClient(f)
	if _, err := c.Create(context.Background(), "o", "u", 0); status.Code(err) != codes.Unavailable {
		t.Fatalf("want Unavailable, got %v", err)
	}
	if f.calls != 2 {
		t.Fatalf("create must be attempted twice, got %d", f.calls)
	}
}

func TestCircuitBreakerOpensAndRecovers(t *testing.T) {
	f := &fakeGRPC{}
	c, states := newClient(f)
	for i := 0; i < 5; i++ {
		f.errs = []error{unavailable(), unavailable(), unavailable()}
		_, _ = c.Get(context.Background(), "o", "1")
	}
	if c.State() != gobreaker.StateOpen {
		t.Fatalf("breaker must be open, got %s", c.State())
	}
	before := f.calls
	if _, err := c.Get(context.Background(), "o", "1"); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("want ErrCircuitOpen, got %v", err)
	}
	if f.calls != before {
		t.Fatal("open breaker must not call jobs")
	}

	time.Sleep(60 * time.Millisecond)
	f.job = &jobsv1.Job{Id: "1"}
	for i := 0; i < 3; i++ {
		if _, err := c.Get(context.Background(), "o", "1"); err != nil {
			t.Fatalf("half-open call %d: %v", i, err)
		}
	}
	if c.State() != gobreaker.StateClosed {
		t.Fatalf("breaker must close after successes, got %s", c.State())
	}
	want := []gobreaker.State{gobreaker.StateOpen, gobreaker.StateHalfOpen, gobreaker.StateClosed}
	if len(*states) != 3 || (*states)[0] != want[0] || (*states)[2] != want[2] {
		t.Fatalf("unexpected transitions %v", *states)
	}
}

type fakeJobs struct {
	mu      sync.Mutex
	jobs    map[string]Job
	owners  map[string]string
	getErr  error
	created int
}

func newFakeJobs() *fakeJobs { return &fakeJobs{jobs: map[string]Job{}, owners: map[string]string{}} }

func (f *fakeJobs) Create(_ context.Context, owner, url string, bitrate int) (Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.created++
	j := Job{ID: "job-" + string(rune('0'+f.created)), VideoID: "dQw4w9WgXcQ", URL: url, BitrateKbps: bitrate, Status: "queued"}
	f.jobs[j.ID], f.owners[j.ID] = j, owner
	return j, nil
}

func (f *fakeJobs) Get(_ context.Context, owner, id string) (Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.getErr != nil {
		return Job{}, f.getErr
	}
	j, ok := f.jobs[id]
	if !ok || f.owners[id] != owner {
		return Job{}, status.Error(codes.NotFound, "not found")
	}
	return j, nil
}

func (f *fakeJobs) List(_ context.Context, owner string, _ int) ([]Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []Job
	for id, j := range f.jobs {
		if f.owners[id] == owner {
			out = append(out, j)
		}
	}
	return out, nil
}

func (f *fakeJobs) DownloadURL(_ context.Context, owner, id string) (Download, error) {
	j, err := f.Get(context.Background(), owner, id)
	if err != nil {
		return Download{}, err
	}
	if j.Status != "completed" {
		return Download{}, status.Error(codes.FailedPrecondition, "not ready")
	}
	return Download{URL: "https://s3.example/x.mp3", Filename: "x.mp3"}, nil
}

type testServer struct {
	*httptest.Server
	jobs *fakeJobs
	reg  *prometheus.Registry
}

func newServer(t *testing.T, burst int) *testServer {
	t.Helper()
	auth, _ := NewAuth(secret, time.Hour)
	fj := newFakeJobs()
	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)
	mux := http.NewServeMux()
	NewAPI(fj, auth, discard).Register(mux, NewIPLimiter(0.001, burst))
	RegisterWeb(mux)
	srv := httptest.NewServer(Middleware(mux, m, discard))
	t.Cleanup(srv.Close)
	return &testServer{Server: srv, jobs: fj, reg: reg}
}

func (s *testServer) do(t *testing.T, method, path, token, body string) (*http.Response, map[string]any) {
	t.Helper()
	req, _ := http.NewRequest(method, s.URL+path, strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var m map[string]any
	_ = json.NewDecoder(res.Body).Decode(&m)
	return res, m
}

func (s *testServer) token(t *testing.T) string {
	_, m := s.do(t, "POST", "/api/v1/auth/token", "", "")
	tok, _ := m["token"].(string)
	if tok == "" {
		t.Fatal("no token issued")
	}
	return tok
}

func TestAPIFlow(t *testing.T) {
	s := newServer(t, 100)
	if res, _ := s.do(t, "GET", "/api/v1/jobs", "", ""); res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("no token: got %d", res.StatusCode)
	}
	tok := s.token(t)

	res, m := s.do(t, "POST", "/api/v1/jobs", tok, `{"url":"https://youtu.be/dQw4w9WgXcQ","bitrate":192}`)
	if res.StatusCode != http.StatusAccepted || m["status"] != "queued" {
		t.Fatalf("create: %d %v", res.StatusCode, m)
	}
	id := m["id"].(string)
	if res.Header.Get("Content-Security-Policy") == "" || res.Header.Get("X-Request-Id") == "" {
		t.Fatal("security headers missing")
	}

	for _, body := range []string{`{"url":"https://evil.com/x"}`, `{"url":"https://youtu.be/dQw4w9WgXcQ","bitrate":64}`, `{`} {
		if res, _ := s.do(t, "POST", "/api/v1/jobs", tok, body); res.StatusCode != http.StatusBadRequest {
			t.Fatalf("body %s: got %d", body, res.StatusCode)
		}
	}

	if res, m := s.do(t, "GET", "/api/v1/jobs/"+id, tok, ""); res.StatusCode != 200 || m["id"] != id {
		t.Fatalf("get: %d %v", res.StatusCode, m)
	}
	if res, _ := s.do(t, "GET", "/api/v1/jobs/"+id+"/download", tok, ""); res.StatusCode != http.StatusConflict {
		t.Fatalf("download not ready: got %d", res.StatusCode)
	}
	other := s.token(t)
	if res, _ := s.do(t, "GET", "/api/v1/jobs/"+id, other, ""); res.StatusCode != http.StatusNotFound {
		t.Fatalf("foreign job: got %d", res.StatusCode)
	}
	if _, m := s.do(t, "GET", "/api/v1/jobs", tok, ""); len(m["jobs"].([]any)) != 1 {
		t.Fatalf("list: %v", m)
	}

	s.jobs.mu.Lock()
	j := s.jobs.jobs[id]
	j.Status = "completed"
	s.jobs.jobs[id] = j
	s.jobs.mu.Unlock()
	if res, m := s.do(t, "GET", "/api/v1/jobs/"+id+"/download", tok, ""); res.StatusCode != 200 || m["url"] == "" {
		t.Fatalf("download: %d %v", res.StatusCode, m)
	}
}

func TestFallbackToCache(t *testing.T) {
	s := newServer(t, 100)
	tok := s.token(t)
	_, m := s.do(t, "POST", "/api/v1/jobs", tok, `{"url":"https://youtu.be/dQw4w9WgXcQ"}`)
	id := m["id"].(string)

	s.jobs.getErr = ErrCircuitOpen
	res, m := s.do(t, "GET", "/api/v1/jobs/"+id, tok, "")
	if res.StatusCode != 200 || m["stale"] != true || res.Header.Get("X-Fallback") != "cache" {
		t.Fatalf("fallback: %d %v", res.StatusCode, m)
	}
	res, _ = s.do(t, "GET", "/api/v1/jobs/unknown", tok, "")
	if res.StatusCode != http.StatusServiceUnavailable || res.Header.Get("Retry-After") == "" {
		t.Fatalf("no cache: got %d", res.StatusCode)
	}
}

func TestRateLimit(t *testing.T) {
	s := newServer(t, 2)
	s.do(t, "POST", "/api/v1/auth/token", "", "")
	s.do(t, "POST", "/api/v1/auth/token", "", "")
	if res, _ := s.do(t, "POST", "/api/v1/auth/token", "", ""); res.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("want 429, got %d", res.StatusCode)
	}
}

func TestWebAndMetrics(t *testing.T) {
	s := newServer(t, 100)
	res, err := http.Get(s.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != 200 || !strings.Contains(string(body), "/static/app.js") {
		t.Fatalf("index: %d", res.StatusCode)
	}
	if res, _ := http.Get(s.URL + "/static/app.js"); res.StatusCode != 200 {
		t.Fatalf("static: %d", res.StatusCode)
	}
	if res, _ := http.Get(s.URL + "/nope"); res.StatusCode != 404 {
		t.Fatalf("unknown path: %d", res.StatusCode)
	}
	n, err := testutil.GatherAndCount(s.reg, "ytmp3_http_requests_total")
	if err != nil || n == 0 {
		t.Fatalf("metrics not collected: %d %v", n, err)
	}
	mfs, _ := s.reg.Gather()
	found := false
	for _, mf := range mfs {
		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "route" && l.GetValue() == "GET /static/" {
					found = true
				}
			}
		}
	}
	if !found {
		t.Fatal("route label must use the mux pattern, not the raw path")
	}
}

func TestClientIP(t *testing.T) {
	r := httptest.NewRequest("GET", "/", nil)
	r.RemoteAddr = "10.0.0.5:1234"
	if ClientIP(r) != "10.0.0.5" {
		t.Fatal(ClientIP(r))
	}
	r.Header.Set("X-Forwarded-For", "1.1.1.1, 203.0.113.7")
	if ClientIP(r) != "203.0.113.7" {
		t.Fatal(ClientIP(r))
	}
}

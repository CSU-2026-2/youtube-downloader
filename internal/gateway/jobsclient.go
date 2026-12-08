package gateway

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/sony/gobreaker/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	jobsv1 "ytmp3/gen/jobs/v1"
	"ytmp3/internal/retry"
)

type Job struct {
	ID          string    `json:"id"`
	VideoID     string    `json:"video_id"`
	URL         string    `json:"url"`
	BitrateKbps int       `json:"bitrate"`
	Status      string    `json:"status"`
	Progress    int       `json:"progress"`
	Title       string    `json:"title,omitempty"`
	DurationSec int       `json:"duration_sec,omitempty"`
	SizeBytes   int64     `json:"size_bytes,omitempty"`
	Error       string    `json:"error,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
	Stale       bool      `json:"stale,omitempty"`
}

type Download struct {
	URL       string    `json:"url"`
	Filename  string    `json:"filename"`
	ExpiresAt time.Time `json:"expires_at"`
}

type JobsAPI interface {
	Create(ctx context.Context, owner, url string, bitrate int) (Job, error)
	Get(ctx context.Context, owner, id string) (Job, error)
	List(ctx context.Context, owner string, limit int) ([]Job, error)
	DownloadURL(ctx context.Context, owner, id string) (Download, error)
}

var ErrCircuitOpen = errors.New("jobs service is unavailable (circuit open)")

type ClientConfig struct {
	Addr           string
	AttemptTimeout time.Duration
	Attempts       int
	BreakerTimeout time.Duration
}

type ResilientClient struct {
	conn    *grpc.ClientConn
	api     jobsv1.JobServiceClient
	cb      *gobreaker.CircuitBreaker[any]
	cfg     ClientConfig
	backoff retry.Policy
	log     *slog.Logger
}

// round_robin + headless Service: запросы распределяются по всем подам jobs,
// а не залипают на одном соединении.
const serviceConfig = `{"loadBalancingConfig":[{"round_robin":{}}]}`

func Dial(cfg ClientConfig, log *slog.Logger, onState func(gobreaker.State)) (*ResilientClient, error) {
	conn, err := grpc.NewClient(cfg.Addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultServiceConfig(serviceConfig),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 30 * time.Second, Timeout: 5 * time.Second}),
	)
	if err != nil {
		return nil, err
	}
	c := NewResilientClient(jobsv1.NewJobServiceClient(conn), cfg, log, onState)
	c.conn = conn
	return c, nil
}

func NewResilientClient(api jobsv1.JobServiceClient, cfg ClientConfig, log *slog.Logger, onState func(gobreaker.State)) *ResilientClient {
	if cfg.Attempts <= 0 {
		cfg.Attempts = 3
	}
	if cfg.AttemptTimeout <= 0 {
		cfg.AttemptTimeout = 3 * time.Second
	}
	if cfg.BreakerTimeout <= 0 {
		cfg.BreakerTimeout = 15 * time.Second
	}
	cb := gobreaker.NewCircuitBreaker[any](gobreaker.Settings{
		Name:        "jobs",
		MaxRequests: 3,
		Interval:    30 * time.Second,
		Timeout:     cfg.BreakerTimeout,
		ReadyToTrip: func(c gobreaker.Counts) bool {
			return c.ConsecutiveFailures >= 5 || (c.Requests >= 10 && c.TotalFailures*2 >= c.Requests)
		},
		IsSuccessful: func(err error) bool { return err == nil || !isTransient(err) },
		OnStateChange: func(_ string, from, to gobreaker.State) {
			log.Warn("circuit breaker state changed", "from", from.String(), "to", to.String())
			if onState != nil {
				onState(to)
			}
		},
	})
	return &ResilientClient{
		api: api, cb: cb, cfg: cfg, log: log,
		backoff: retry.Policy{Attempts: cfg.Attempts, Base: 100 * time.Millisecond, Max: time.Second},
	}
}

func (c *ResilientClient) Close() error {
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

func (c *ResilientClient) State() gobreaker.State { return c.cb.State() }

func isTransient(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Aborted, codes.Internal, codes.Unknown:
		return true
	}
	return false
}

func call[T any](ctx context.Context, c *ResilientClient, idempotent bool, fn func(ctx context.Context) (T, error)) (T, error) {
	policy := c.backoff
	if !idempotent {
		policy.Attempts = min(policy.Attempts, 2)
	}
	res, err := c.cb.Execute(func() (any, error) {
		var out T
		err := retry.Do(ctx, policy, func(ctx context.Context) error {
			actx, cancel := context.WithTimeout(ctx, c.cfg.AttemptTimeout)
			defer cancel()
			var err error
			out, err = fn(actx)
			if err != nil && !isTransient(err) {
				return retry.Permanent(err)
			}
			return err
		})
		return out, unwrapPermanent(err)
	})
	if errors.Is(err, gobreaker.ErrOpenState) || errors.Is(err, gobreaker.ErrTooManyRequests) {
		var zero T
		return zero, ErrCircuitOpen
	}
	if err != nil {
		var zero T
		return zero, err
	}
	return res.(T), nil
}

func unwrapPermanent(err error) error {
	if err == nil {
		return nil
	}
	if retry.IsPermanent(err) {
		return errors.Unwrap(err)
	}
	return err
}

func (c *ResilientClient) Create(ctx context.Context, owner, url string, bitrate int) (Job, error) {
	return call(ctx, c, false, func(ctx context.Context) (Job, error) {
		j, err := c.api.CreateJob(ctx, &jobsv1.CreateJobRequest{Owner: owner, SourceUrl: url, BitrateKbps: int32(bitrate)})
		return fromProto(j), err
	})
}

func (c *ResilientClient) Get(ctx context.Context, owner, id string) (Job, error) {
	return call(ctx, c, true, func(ctx context.Context) (Job, error) {
		j, err := c.api.GetJob(ctx, &jobsv1.GetJobRequest{Owner: owner, Id: id})
		return fromProto(j), err
	})
}

func (c *ResilientClient) List(ctx context.Context, owner string, limit int) ([]Job, error) {
	return call(ctx, c, true, func(ctx context.Context) ([]Job, error) {
		r, err := c.api.ListJobs(ctx, &jobsv1.ListJobsRequest{Owner: owner, Limit: int32(limit)})
		if err != nil {
			return nil, err
		}
		out := make([]Job, 0, len(r.GetJobs()))
		for _, j := range r.GetJobs() {
			out = append(out, fromProto(j))
		}
		return out, nil
	})
}

func (c *ResilientClient) DownloadURL(ctx context.Context, owner, id string) (Download, error) {
	return call(ctx, c, true, func(ctx context.Context) (Download, error) {
		r, err := c.api.GetDownloadURL(ctx, &jobsv1.GetDownloadURLRequest{Owner: owner, Id: id})
		if err != nil {
			return Download{}, err
		}
		return Download{URL: r.GetUrl(), Filename: r.GetFilename(), ExpiresAt: ts(r.GetExpiresAt())}, nil
	})
}

var statusNames = map[jobsv1.JobStatus]string{
	jobsv1.JobStatus_JOB_STATUS_QUEUED:     "queued",
	jobsv1.JobStatus_JOB_STATUS_PROCESSING: "processing",
	jobsv1.JobStatus_JOB_STATUS_COMPLETED:  "completed",
	jobsv1.JobStatus_JOB_STATUS_FAILED:     "failed",
}

func fromProto(j *jobsv1.Job) Job {
	if j == nil {
		return Job{}
	}
	return Job{
		ID:          j.GetId(),
		VideoID:     j.GetVideoId(),
		URL:         j.GetSourceUrl(),
		BitrateKbps: int(j.GetBitrateKbps()),
		Status:      statusNames[j.GetStatus()],
		Progress:    int(j.GetProgress()),
		Title:       j.GetTitle(),
		DurationSec: int(j.GetDurationSec()),
		SizeBytes:   j.GetSizeBytes(),
		Error:       j.GetError(),
		CreatedAt:   ts(j.GetCreatedAt()),
		UpdatedAt:   ts(j.GetUpdatedAt()),
	}
}

func ts(t *timestamppb.Timestamp) time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.AsTime()
}

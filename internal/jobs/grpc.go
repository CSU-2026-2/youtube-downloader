package jobs

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	jobsv1 "ytmp3/gen/jobs/v1"
)

type GRPCServer struct {
	jobsv1.UnimplementedJobServiceServer
	svc *Service
	log *slog.Logger
}

func NewGRPCServer(svc *Service, log *slog.Logger) *GRPCServer {
	return &GRPCServer{svc: svc, log: log}
}

func (g *GRPCServer) CreateJob(ctx context.Context, r *jobsv1.CreateJobRequest) (*jobsv1.Job, error) {
	j, err := g.svc.Create(ctx, r.GetOwner(), r.GetSourceUrl(), int(r.GetBitrateKbps()))
	if err != nil {
		return nil, g.toStatus(err)
	}
	return toProto(j), nil
}

func (g *GRPCServer) GetJob(ctx context.Context, r *jobsv1.GetJobRequest) (*jobsv1.Job, error) {
	j, err := g.svc.Get(ctx, r.GetOwner(), r.GetId())
	if err != nil {
		return nil, g.toStatus(err)
	}
	return toProto(j), nil
}

func (g *GRPCServer) ListJobs(ctx context.Context, r *jobsv1.ListJobsRequest) (*jobsv1.ListJobsResponse, error) {
	list, err := g.svc.List(ctx, r.GetOwner(), int(r.GetLimit()))
	if err != nil {
		return nil, g.toStatus(err)
	}
	resp := &jobsv1.ListJobsResponse{Jobs: make([]*jobsv1.Job, 0, len(list))}
	for _, j := range list {
		resp.Jobs = append(resp.Jobs, toProto(j))
	}
	return resp, nil
}

func (g *GRPCServer) GetDownloadURL(ctx context.Context, r *jobsv1.GetDownloadURLRequest) (*jobsv1.GetDownloadURLResponse, error) {
	l, err := g.svc.DownloadURL(ctx, r.GetOwner(), r.GetId())
	if err != nil {
		return nil, g.toStatus(err)
	}
	return &jobsv1.GetDownloadURLResponse{
		Url:       l.URL,
		Filename:  l.Filename,
		ExpiresAt: timestamppb.New(l.ExpiresAt),
	}, nil
}

func (g *GRPCServer) toStatus(err error) error {
	switch {
	case errors.Is(err, ErrInvalidArgument):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, ErrNotFound):
		return status.Error(codes.NotFound, "job not found")
	case errors.Is(err, ErrNotReady):
		return status.Error(codes.FailedPrecondition, "job is not completed yet")
	case errors.Is(err, ErrUnavailable):
		g.log.Warn("dependency unavailable", "err", err)
		return status.Error(codes.Unavailable, "temporarily unavailable")
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "deadline exceeded")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "canceled")
	default:
		g.log.Error("internal error", "err", err)
		return status.Error(codes.Internal, "internal error")
	}
}

var statusToProto = map[Status]jobsv1.JobStatus{
	StatusQueued:     jobsv1.JobStatus_JOB_STATUS_QUEUED,
	StatusProcessing: jobsv1.JobStatus_JOB_STATUS_PROCESSING,
	StatusCompleted:  jobsv1.JobStatus_JOB_STATUS_COMPLETED,
	StatusFailed:     jobsv1.JobStatus_JOB_STATUS_FAILED,
}

func toProto(j *Job) *jobsv1.Job {
	return &jobsv1.Job{
		Id:          j.ID,
		Owner:       j.Owner,
		SourceUrl:   j.SourceURL,
		VideoId:     j.VideoID,
		BitrateKbps: int32(j.BitrateKbps),
		Status:      statusToProto[j.Status],
		Progress:    int32(j.Progress),
		Title:       j.Title,
		DurationSec: int32(j.DurationSec),
		SizeBytes:   j.SizeBytes,
		Error:       j.Error,
		CreatedAt:   timestamppb.New(j.CreatedAt),
		UpdatedAt:   timestamppb.New(j.UpdatedAt),
	}
}

package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"ytmp3/internal/youtube"
)

type API struct {
	jobs  JobsAPI
	auth  *Auth
	cache *jobCache
	log   *slog.Logger
}

func NewAPI(jobs JobsAPI, auth *Auth, log *slog.Logger) *API {
	return &API{jobs: jobs, auth: auth, cache: newJobCache(10000, 30*time.Minute), log: log}
}

type ctxKey struct{}

func owner(r *http.Request) string { s, _ := r.Context().Value(ctxKey{}).(string); return s }

func (a *API) Register(mux *http.ServeMux, createLimit *IPLimiter) {
	mux.Handle("POST /api/v1/auth/token", createLimit.Wrap(http.HandlerFunc(a.token)))
	mux.Handle("POST /api/v1/jobs", a.authed(createLimit.Wrap(http.HandlerFunc(a.createJob))))
	mux.Handle("GET /api/v1/jobs", a.authed(http.HandlerFunc(a.listJobs)))
	mux.Handle("GET /api/v1/jobs/{id}", a.authed(http.HandlerFunc(a.getJob)))
	mux.Handle("GET /api/v1/jobs/{id}/download", a.authed(http.HandlerFunc(a.download)))
}

func (a *API) authed(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sub, err := a.auth.Verify(bearer(r))
		if err != nil {
			writeError(w, http.StatusUnauthorized, "invalid or missing token")
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), ctxKey{}, sub)))
	})
}

func (a *API) token(w http.ResponseWriter, r *http.Request) {
	sub, _ := a.auth.Verify(bearer(r))
	tok, exp, err := a.auth.Issue(sub)
	if err != nil {
		a.log.Error("issue token", "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"token": tok, "expires_at": exp.UTC()})
}

func (a *API) createJob(w http.ResponseWriter, r *http.Request) {
	var req struct {
		URL     string `json:"url"`
		Bitrate int    `json:"bitrate"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if _, err := youtube.ExtractVideoID(req.URL); err != nil {
		writeError(w, http.StatusBadRequest, "url must be a YouTube video link")
		return
	}
	if _, err := youtube.NormalizeBitrate(req.Bitrate); err != nil {
		writeError(w, http.StatusBadRequest, "bitrate must be one of 128, 192, 256, 320")
		return
	}
	j, err := a.jobs.Create(r.Context(), owner(r), req.URL, req.Bitrate)
	if err != nil {
		a.fail(w, err)
		return
	}
	a.cache.put(owner(r), j)
	code := http.StatusAccepted
	if j.Status == "completed" {
		code = http.StatusOK
	}
	writeJSON(w, code, j)
}

func (a *API) getJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	j, err := a.jobs.Get(r.Context(), owner(r), id)
	if err != nil {
		if transientErr(err) {
			if cached, ok := a.cache.get(owner(r), id); ok {
				cached.Stale = true
				w.Header().Set("X-Fallback", "cache")
				writeJSON(w, http.StatusOK, cached)
				return
			}
		}
		a.fail(w, err)
		return
	}
	a.cache.put(owner(r), j)
	writeJSON(w, http.StatusOK, j)
}

func (a *API) listJobs(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	list, err := a.jobs.List(r.Context(), owner(r), limit)
	if err != nil {
		a.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": list})
}

func (a *API) download(w http.ResponseWriter, r *http.Request) {
	d, err := a.jobs.DownloadURL(r.Context(), owner(r), r.PathValue("id"))
	if err != nil {
		a.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, d)
}

func transientErr(err error) bool {
	return errors.Is(err, ErrCircuitOpen) || isTransient(err)
}

func (a *API) fail(w http.ResponseWriter, err error) {
	if errors.Is(err, ErrCircuitOpen) {
		w.Header().Set("Retry-After", "10")
		writeError(w, http.StatusServiceUnavailable, "service is temporarily unavailable, try again later")
		return
	}
	switch status.Code(err) {
	case codes.InvalidArgument:
		writeError(w, http.StatusBadRequest, status.Convert(err).Message())
	case codes.NotFound:
		writeError(w, http.StatusNotFound, "job not found")
	case codes.FailedPrecondition:
		writeError(w, http.StatusConflict, "job is not completed yet")
	case codes.Unavailable, codes.ResourceExhausted:
		w.Header().Set("Retry-After", "5")
		writeError(w, http.StatusServiceUnavailable, "service is temporarily unavailable, try again later")
	case codes.DeadlineExceeded:
		writeError(w, http.StatusGatewayTimeout, "upstream timeout")
	default:
		a.log.Error("jobs call failed", "err", err)
		writeError(w, http.StatusBadGateway, "upstream error")
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

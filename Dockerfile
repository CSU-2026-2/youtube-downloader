# syntax=docker/dockerfile:1.7
ARG GO_VERSION=1.26

FROM --platform=$BUILDPLATFORM golang:${GO_VERSION}-bookworm AS src
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY api ./api
COPY gen ./gen
COPY internal ./internal
COPY cmd ./cmd
ARG TARGETOS TARGETARCH
ENV CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH

FROM src AS build-gateway
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/gateway

FROM src AS build-jobs
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/jobs

FROM src AS build-downloader
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/downloader

FROM gcr.io/distroless/static-debian12:nonroot AS gateway
COPY --from=build-gateway /out/app /app
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/app"]

FROM gcr.io/distroless/static-debian12:nonroot AS jobs
COPY --from=build-jobs /out/app /app
USER 65532:65532
EXPOSE 9090
ENTRYPOINT ["/app"]

FROM denoland/deno:bin AS deno
FROM mwader/static-ffmpeg:7.1 AS ffmpeg

FROM python:3.13-slim-bookworm AS downloader
ARG YTDLP_VERSION=
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && pip install --no-cache-dir "yt-dlp[default]${YTDLP_VERSION:+==${YTDLP_VERSION}}" \
 && useradd --uid 10001 --system --no-create-home --shell /usr/sbin/nologin app \
 && mkdir /work && chown app /work
COPY --from=deno /deno /usr/local/bin/deno
COPY --from=ffmpeg /ffmpeg /ffprobe /usr/local/bin/
COPY --from=build-downloader /out/app /usr/local/bin/downloader
ENV WORK_DIR=/work HOME=/tmp PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
USER 10001:10001
EXPOSE 8081
ENTRYPOINT ["downloader"]

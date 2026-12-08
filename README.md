# ytmp3 — конвертер YouTube → MP3

Распределённая система из трёх Go-микросервисов
в Kubernetes с Kafka, gRPC, Helm, Argo CD и Chaos Mesh.

- Архитектура: [docs/architecture.md](docs/architecture.md)
- Helm-чарты и GitOps: отдельный репозиторий `ytmp3-helm`

## Структура

```
api/proto/        gRPC-контракт (jobs.v1)
gen/              сгенерированный Go-код из proto (коммитится)
internal/events/  контракт сообщений Kafka
internal/youtube/ валидация ссылок YouTube
cmd/<service>/    точки входа сервисов (gateway, jobs, downloader)
deploy/local/     docker-compose для локальной разработки
```

## Локальный запуск

Требования: Go 1.26+, Docker, `yt-dlp` и `ffmpeg` (для downloader).

```bash
make up      # Kafka, MinIO (локальный S3)
make test
```

Перегенерация gRPC-кода: `make proto`
(нужны `protoc`, `protoc-gen-go`, `protoc-gen-go-grpc`).

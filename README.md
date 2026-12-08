# ytmp3 — конвертер YouTube → MP3

Распределённая система из трёх Go-микросервисов
в Kubernetes с Kafka, gRPC, Helm, Argo CD и Chaos Mesh.

- Архитектура: [docs/architecture.md](docs/architecture.md)
- Helm-чарты и GitOps: отдельный репозиторий `ytmp3-helm`

## Структура

```
api/proto/        gRPC-контракт (jobs.v1)
gen/              сгенерированный Go-код из proto (коммитится)
cmd/<service>/    точки входа сервисов (gateway, jobs, downloader)
internal/jobs/    логика сервиса jobs: задачи, кэш, gRPC, обработка статусов
internal/events/  контракт сообщений Kafka
internal/kafkax/  producer/consumer Kafka (at-least-once)
internal/s3x/     клиент S3
internal/youtube/ валидация ссылок YouTube
internal/retry/   повторы с экспоненциальной задержкой
internal/config/  чтение настроек из переменных окружения
deploy/local/     docker-compose и переменные для локальной разработки
```

## Локальный запуск

Требования: Go 1.26+, Docker, `yt-dlp` и `ffmpeg` (для downloader).

```bash
make up      # Kafka и локальный S3 (SeaweedFS)
make test
```

Запуск сервиса jobs:

```bash
set -a; . deploy/local/jobs.env.example; set +a
go run ./cmd/jobs
```

## Сервисы

### jobs (gRPC :9090)

Принимает задачи от gateway, хранит состояние в S3, отправляет команды воркерам
через Kafka и обновляет задачи по их статусам.

| Переменная | По умолчанию | Описание |
|---|---|---|
| `GRPC_ADDR` | `:9090` | адрес gRPC-сервера |
| `KAFKA_BROKERS` | `localhost:9092` | брокеры через запятую |
| `KAFKA_GROUP` | `jobs` | consumer group для топика статусов |
| `KAFKA_PARTITIONS` / `KAFKA_REPLICATION_FACTOR` | `3` / `1` | параметры создаваемых топиков |
| `S3_ENDPOINT` | `s3.regru.cloud` | адрес S3 |
| `S3_BUCKET` | — | бакет (обязательно) |
| `S3_ACCESS_KEY` / `S3_SECRET_KEY` | — | ключи S3 (обязательно, из Secret) |
| `S3_PREFIX` | `ytmp3/` | префикс всех ключей приложения |
| `S3_REGION`, `S3_USE_SSL` | —, `true` | регион и TLS |
| `PRESIGN_TTL` | `15m` | срок действия ссылки на скачивание |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |

Health-проверки — стандартный gRPC Health: сервис `liveness` для livenessProbe,
пустое имя (общий статус) для readinessProbe. Если S3 недоступен три проверки
подряд, под снимается с трафика. Включён gRPC reflection, поэтому сервис можно
вызывать через `grpcurl`:

```bash
grpcurl -plaintext -d '{"owner":"demo","source_url":"https://youtu.be/dQw4w9WgXcQ"}' localhost:9090 jobs.v1.JobService/CreateJob
```

Перегенерация gRPC-кода: `make proto`
(нужны `protoc`, `protoc-gen-go`, `protoc-gen-go-grpc`).

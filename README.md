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
internal/downloader/ воркер: yt-dlp + ffmpeg, загрузка в S3, события статуса
internal/httpx/   HTTP health-проверки (/healthz, /readyz)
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

Запуск воркера (в соседнем терминале, нужны `yt-dlp` и `ffmpeg`):

```bash
set -a; . deploy/local/jobs.env.example; set +a
go run ./cmd/downloader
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

### downloader (HTTP :8081 — только health)

Читает `ytmp3.download.requested` в consumer group `downloader`, конвертирует
ролик и публикует события в `ytmp3.download.status`. Одна реплика обрабатывает
одну задачу за раз; число реплик масштабирует KEDA по отставанию consumer group.

| Переменная | По умолчанию | Описание |
|---|---|---|
| `HTTP_ADDR` | `:8081` | `/healthz` (liveness), `/readyz` (readiness) |
| `KAFKA_BROKERS`, `KAFKA_GROUP` | `localhost:9092`, `downloader` | Kafka |
| `S3_*` | | как у jobs |
| `WORK_DIR` | системный tmp | каталог временных файлов (в Kubernetes — `emptyDir`) |
| `JOB_TIMEOUT` | `10m` | максимум на одну задачу |
| `MAX_VIDEO_DURATION` | `30m` | более длинные ролики отклоняются |
| `PROGRESS_PERIOD` | `2s` | не чаще одного события прогресса за период |
| `FFMPEG_THREADS` | `1` | потоки ffmpeg (по CPU limit контейнера) |
| `YTDLP_COOKIES_FILE` | — | cookies.txt, если YouTube требует вход («not a bot») |
| `YTDLP_PROXY` | — | прокси для yt-dlp |
| `POD_NAME` | hostname | имя воркера в событиях |

Поведение:

- **Идемпотентность.** Если mp3 с таким ключом уже есть в S3 (повторная доставка
  сообщения), конвертация пропускается и сразу отправляется `completed`.
- **Ошибки ролика** (приватный, удалён, возрастное ограничение, трансляция,
  слишком длинный) завершают задачу статусом `failed` с понятным текстом.
- **Ошибки инфраструктуры** (S3, Kafka, нет yt-dlp) не коммитят сообщение —
  оно будет обработано повторно, в том числе другой репликой.
- **Остановка пода.** По SIGTERM воркер перестаёт брать новые задачи, но текущую
  доводит до конца (нужен большой `terminationGracePeriodSeconds`). При таймауте
  убивается вся группа процессов yt-dlp/ffmpeg.
- В yt-dlp всегда передаётся канонический URL, собранный из проверенного ID ролика.

Перегенерация gRPC-кода: `make proto`
(нужны `protoc`, `protoc-gen-go`, `protoc-gen-go-grpc`).

# ytmp3 — конвертер YouTube → MP3

Распределённая система из трёх Go-микросервисов
в Kubernetes с Kafka, gRPC, Helm, Argo CD и Chaos Mesh.

- Архитектура: [docs/architecture.md](docs/architecture.md)
- Развёртывание (Helm, Argo CD, секреты, квота): [docs/deploy.md](docs/deploy.md)
- Безопасность (RBAC, секреты): [docs/security.md](docs/security.md)
- Нагрузочное тестирование: [docs/loadtest.md](docs/loadtest.md)
- Chaos Mesh: [docs/chaos.md](docs/chaos.md)
- Сайт: https://team3.kubepractice.ru

## Структура

```
api/proto/        gRPC-контракт (jobs.v1)
gen/              сгенерированный Go-код из proto (коммитится)
cmd/<service>/    точки входа сервисов (gateway, jobs, downloader)
internal/gateway/ HTTP API, JWT, gRPC-клиент с retry/circuit breaker, веб-интерфейс
internal/jobs/    логика сервиса jobs: задачи, кэш, gRPC, обработка статусов
internal/downloader/ воркер: yt-dlp + ffmpeg, загрузка в S3, события статуса
internal/httpx/   HTTP health-проверки (/healthz, /readyz)
internal/events/  контракт сообщений Kafka
internal/kafkax/  producer/consumer Kafka (at-least-once)
internal/s3x/     клиент S3
internal/youtube/ валидация ссылок YouTube
internal/retry/   повторы с экспоненциальной задержкой
internal/config/  чтение настроек из переменных окружения
deploy/helm/ytmp3 Helm-чарт всего приложения (сервисы, Kafka, секреты, HPA/KEDA, HTTPRoute)
deploy/chaos/     эксперименты Chaos Mesh (применяются вручную)
deploy/loadtest/  сценарии нагрузочного теста k6
deploy/local/     docker-compose и переменные для локальной разработки
Dockerfile        образы всех сервисов (targets: gateway, jobs, downloader)
.github/workflows CI: тесты, сборка и публикация образов в GHCR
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

Запуск gateway (третий терминал), затем откройте http://localhost:8080:

```bash
JWT_SECRET=local-dev-secret-local-dev-secret-123 go run ./cmd/gateway
```

## Docker-образы

Один `Dockerfile`, по target на сервис:

| Образ | База | Содержимое |
|---|---|---|
| `gateway`, `jobs` | `distroless/static:nonroot` | статический Go-бинарник, ~25 МБ |
| `downloader` | `python:3.13-slim` | бинарник + yt-dlp + ffmpeg/ffprobe (static) + deno (JS-рантайм, нужен yt-dlp для YouTube) |

Все контейнеры работают не от root и совместимы с `readOnlyRootFilesystem`
(downloader пишет только в `/tmp` и `/work` — в Kubernetes это `emptyDir`).

```bash
make images                      # собрать все образы локально
docker build --target downloader --build-arg YTDLP_VERSION=2026.12.06 .   # зафиксировать версию yt-dlp
```

## CI/CD

`.github/workflows/ci.yml`:

1. **test** — `gofmt`, `go vet`, `go test -race` с покрытием (итог в summary запуска).
2. **image** — матрица по трём сервисам: сборка образа с кэшем GitHub Actions,
   публикация в GHCR (на pull request только сборка, без публикации).

Образы:

```
ghcr.io/csu-2026-2/youtube-downloader-gateway
ghcr.io/csu-2026-2/youtube-downloader-jobs
ghcr.io/csu-2026-2/youtube-downloader-downloader
```

Теги: `sha-<короткий хеш>` (неизменяемый, его использует деплой), `latest` для
`main`, `X.Y.Z` для git-тегов `vX.Y.Z`.

3. **deploy** — после публикации образов записывает тег `sha-<хеш>` в
   `deploy/helm/ytmp3/values.yaml` и коммитит в `main`; Argo CD синхронизирует кластер.

## Сервисы

### gateway (HTTP :8080)

Единственная точка входа снаружи: веб-интерфейс и REST API.

| Метод | Путь | Описание |
|---|---|---|
| `POST` | `/api/v1/auth/token` | анонимный JWT (с действующим токеном — продление для того же пользователя) |
| `POST` | `/api/v1/jobs` | `{"url": "...", "bitrate": 320}` → `202` задача или `200` готовая из кэша |
| `GET` | `/api/v1/jobs` | последние задачи пользователя |
| `GET` | `/api/v1/jobs/{id}` | статус и прогресс |
| `GET` | `/api/v1/jobs/{id}/download` | `{"url": ...}` — временная ссылка на mp3 в S3 |
| `GET` | `/healthz`, `/readyz`, `/metrics` | health-проверки и метрики Prometheus |

Все `/api/v1/jobs*` требуют `Authorization: Bearer <token>`; пользователь видит
только свои задачи.

Устойчивость вызовов jobs:

- **Таймаут** на каждую попытку (`JOBS_TIMEOUT`).
- **Retry** с экспоненциальной задержкой для `Unavailable`, `DeadlineExceeded` и т.п.
  Чтение — до `JOBS_ATTEMPTS` попыток, создание задачи — не более двух.
- **Circuit breaker** (sony/gobreaker): открывается после 5 подряд неудач или при
  ≥50% ошибок из 10+ запросов; пока открыт, gateway сразу отвечает `503` с
  `Retry-After`, не нагружая jobs. Через `BREAKER_OPEN_TIMEOUT` пропускает пробные
  запросы (half-open). Состояние — в метрике `ytmp3_jobs_circuit_breaker_state`.
- **Fallback.** Если jobs недоступен, `GET /api/v1/jobs/{id}` отдаёт последнее известное
  состояние из памяти с полем `"stale": true` и заголовком `X-Fallback: cache`.
- Ошибки бизнес-логики (`NotFound`, `InvalidArgument`) не повторяются и breaker не открывают.
- Клиент gRPC использует `round_robin`: в Kubernetes адрес jobs указывается как
  `dns:///<headless-service>:9090`, и запросы распределяются по всем подам.

| Переменная | По умолчанию | Описание |
|---|---|---|
| `HTTP_ADDR` | `:8080` | адрес HTTP |
| `JWT_SECRET` | — | ключ подписи HS256, ≥32 байт (обязательно, из Secret) |
| `TOKEN_TTL` | `168h` | срок жизни токена |
| `JOBS_ADDR` | `localhost:9090` | адрес jobs |
| `JOBS_TIMEOUT`, `JOBS_ATTEMPTS` | `3s`, `3` | таймаут попытки и число попыток |
| `BREAKER_OPEN_TIMEOUT` | `15s` | сколько breaker остаётся открытым |
| `RATE_LIMIT_RPS`, `RATE_LIMIT_BURST` | `1`, `10` | лимит на IP для выдачи токенов и создания задач |

Безопасность: CSP, HSTS, `X-Frame-Options`, ограничение размера тела запроса,
rate limit по IP (адрес клиента — последний в `X-Forwarded-For` от Envoy Gateway).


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

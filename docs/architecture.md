# Архитектура ytmp3

Сервис принимает ссылку на YouTube, конвертирует звук в mp3 и отдаёт файл
по временной ссылке.

## Компоненты

```mermaid
flowchart LR
    U["Браузер"] -->|"HTTPS"| I["Envoy Gateway<br/>HTTPRoute, TLS"]
    I --> G["gateway<br/>HTTP, JWT, UI"]
    G -->|"gRPC<br/>retry + circuit breaker"| J["jobs<br/>gRPC"]
    J -->|"ytmp3.download.requested"| K{{"Kafka"}}
    K -->|"ytmp3.download.requested"| D["downloader<br/>yt-dlp + ffmpeg"]
    D -->|"ytmp3.download.status"| K
    K -->|"ytmp3.download.status"| J
    D -->|"PUT mp3"| S[("S3 reg.ru")]
    J -->|"состояние задач, presigned URL"| S
    U -.->|"GET mp3 по presigned URL"| S
```

| Сервис | Роль | Протоколы | Масштабирование |
|---|---|---|---|
| **gateway** | Веб-интерфейс и публичный REST API, выдача JWT, rate limit, проверка ссылок | HTTP :8080 → gRPC-клиент | HPA по CPU |
| **jobs** | Хранит состояние задач в S3, публикует команды в Kafka, принимает статусы, кэш готовых файлов, presigned-ссылки | gRPC :9090, Kafka producer/consumer | HPA по CPU |
| **downloader** | Воркер: скачивает аудио через yt-dlp, кодирует в mp3 через ffmpeg, кладёт в S3 | Kafka consumer/producer, S3 | KEDA по отставанию consumer group (создаёт HPA) |

Инфраструктура в namespace `team3-ns`: Kafka (KRaft, 1 брокер).
S3 — внешний (s3.regru.cloud), секреты — OpenBao → External Secrets → Kubernetes Secret.

## Хранение состояния

Отдельной базы данных нет: состояние задач хранится в том же S3-бакете.

| Ключ | Содержимое |
|---|---|
| `jobs/<job_id>.json` | статус, прогресс, название, ошибка, владелец |
| `owners/<owner>/<job_id>` | индекс задач пользователя (пустой объект) |
| `mp3/<video_id>_<bitrate>.mp3` | готовый файл; его наличие — кэш повторных запросов |

Сервисы остаются stateless, внутри кластера данные хранит только Kafka.
Гонок при обновлении статуса нет: события одной задачи лежат в одной партиции
Kafka и обрабатываются одной репликой jobs последовательно.

## Сценарий

1. Браузер получает анонимный JWT: `POST /api/v1/auth/token`.
2. `POST /api/v1/jobs {url, bitrate}` — gateway валидирует ссылку (только хосты YouTube)
   и вызывает `jobs.CreateJob` по gRPC.
3. jobs: если такой `video_id + bitrate` уже готов — сразу возвращает готовую задачу (кэш).
   Иначе пишет `jobs/<id>.json` в S3 (`queued`) и публикует `DownloadRequested` в Kafka.
4. downloader (consumer group) берёт сообщение, шлёт `processing`/`progress`,
   конвертирует, загружает `mp3/<video_id>_<bitrate>.mp3` в S3, шлёт `completed` (или `failed`).
5. jobs читает статусы и обновляет `jobs/<id>.json`. Обработка идемпотентна:
   повторное событие не ломает состояние.
6. Браузер опрашивает `GET /api/v1/jobs/{id}`, по готовности
   `GET /api/v1/jobs/{id}/download` → 302 на presigned URL S3.

## Почему так

- **Kafka между jobs и downloader.** Конвертация долгая (секунды–минуты) и тяжёлая по CPU.
  Очередь развязывает приём запросов и обработку: gateway/jobs отвечают сразу,
  воркеры масштабируются независимо, при падении воркера сообщение не теряется
  (offset коммитится только после обработки → at-least-once).
- **gRPC между gateway и jobs.** Синхронный запрос-ответ с типизированным контрактом
  (`api/proto`). На клиенте — таймауты, retry с backoff для `Unavailable` и
  circuit breaker: при падении jobs gateway быстро отвечает 503, а не копит запросы.
- **Ключ Kafka = job_id.** Все события одной задачи в одной партиции → порядок сохраняется.
- **Файлы в S3, а не в поде.** Поды stateless, их можно убивать (Chaos Mesh) и масштабировать.
  Скачивание идёт напрямую из S3 по presigned URL — трафик не проходит через gateway.
- **Защита от SSRF.** В yt-dlp передаётся только канонический URL, собранный из
  проверенного 11-символьного ID, а не строка пользователя.

- **KEDA для воркера.** Нагрузка downloader определяется длиной очереди, а не CPU:
  ScaledObject масштабирует по отставанию consumer group (KEDA сам создаёт HPA).

## Отказоустойчивость

| Механизм | Где |
|---|---|
| liveness / readiness / startup probes | все сервисы |
| HPA | gateway, jobs (по CPU); downloader через KEDA (по lag Kafka) |
| Retry + Circuit Breaker | gateway → jobs (gRPC) |
| Fallback на последний известный статус | gateway, если jobs недоступен |
| Rate limit по IP | gateway |
| Retry с backoff при подключении | Kafka, S3 |
| At-least-once + идемпотентность | обработка событий Kafka |
| PodDisruptionBudget, ≥2 реплики | gateway, jobs |
| Graceful shutdown | все сервисы (SIGTERM) |
| Chaos Mesh | PodChaos (kill downloader/jobs), NetworkChaos (задержки до Kafka) |

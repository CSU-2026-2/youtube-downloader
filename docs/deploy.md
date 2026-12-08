# Развёртывание в Kubernetes

Кластер: namespace `team3-ns`, Argo CD проект `team3`, сайт — https://team3.kubepractice.ru.

## Что разворачивает чарт `deploy/helm/ytmp3`

| Ресурс | Назначение |
|---|---|
| `Deployment` gateway, jobs, downloader | сервисы; у каждого свой `ServiceAccount` без токена API |
| `StatefulSet` kafka + PVC `local-path` 2Gi | брокер Kafka 4 в режиме KRaft, один узел |
| `Service` gateway (ClusterIP), jobs (headless), kafka | headless у jobs — чтобы gRPC балансировал запросы по подам (`round_robin`) |
| `HTTPRoute` → Gateway `default/eg` | HTTPS на `team3.kubepractice.ru` (TLS завершается на Envoy Gateway, сертификат `*.kubepractice.ru`) |
| `ExternalSecret` s3, gateway | ключи S3 и JWT из OpenBao → Kubernetes Secret |
| `ConfigMap` config | общие настройки (Kafka, S3) |
| `HorizontalPodAutoscaler` gateway, jobs | 2–3 реплики по CPU 70% |
| `ScaledObject` (KEDA) downloader | 1–3 реплики по отставанию consumer group `downloader` (lag > 2 на реплику) |
| `PodDisruptionBudget` gateway, jobs | минимум 1 доступный под |

Безопасность подов: `runAsNonRoot`, `readOnlyRootFilesystem` (кроме Kafka),
без capabilities, `seccompProfile: RuntimeDefault`, `automountServiceAccountToken: false`.
Пробы: gateway и downloader — HTTP `/healthz` и `/readyz`, jobs — нативные gRPC-пробы,
Kafka — TCP.

### Бюджет ресурсов (квота namespace: 2 CPU / 4 GiB)

| Компонент | Реплики | requests | limits |
|---|---|---|---|
| kafka | 1 | 100m / 384Mi | 400m / 768Mi |
| gateway | 2–3 | 50m / 48Mi | 100m / 96Mi |
| jobs | 2–3 | 50m / 48Mi | 100m / 96Mi |
| downloader | 1–3 | 150m / 192Mi | 300m / 512Mi |
| **итого минимум** | | 450m / 768Mi | 1100m / 1664Mi |
| **итого максимум** | | 850m / 1248Mi | 1900m / 2880Mi |

Запас 100m CPU по limits — на один временный под при обновлении gateway или jobs
(`maxSurge: 1`). Downloader обновляется без временных подов (`maxSurge: 0`).

## Секреты в OpenBao

Область `team3-ns`, KV-движок `secret/`:

| Запись | Поля | Назначение |
|---|---|---|
| `ytmp3-s3` | `access_key`, `secret_key` | доступ к бакету `team3` в s3.regru.cloud |
| `ytmp3-gateway` | `jwt_secret` | ключ подписи JWT, ≥32 символов |
| `ytmp3-youtube` (опционально) | `cookies` | cookies.txt для yt-dlp, включается `downloader.cookies.enabled` |

## GitOps-поток

```mermaid
flowchart LR
    Dev["git push (код)"] --> CI["GitHub Actions:<br/>test → image"]
    CI -->|"push"| GHCR["ghcr.io/csu-2026-2/<br/>youtube-downloader-*:sha-xxxxxxx"]
    CI -->|"commit image.tag<br/>[skip ci]"| Git["deploy/helm/ytmp3/values.yaml"]
    Git -->|"auto sync"| Argo["Argo CD<br/>team3-ytmp3"]
    Argo -->|"helm template + apply"| K8s["team3-ns"]
    K8s -->|"pull"| GHCR
```

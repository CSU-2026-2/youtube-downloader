# Chaos Mesh: эксперименты

Манифесты лежат в [`deploy/chaos/`](../deploy/chaos). Они не входят в Helm-чарт: Argo CD
не должен постоянно применять сбои, поэтому эксперименты запускаются вручную через `kubectl`.

Каждый эксперимент проверяет одну гипотезу:
- что ломаем;
- какой механизм должен спасти;
- по каким признакам видно, что механизм сработал.

## Подготовка

Во время экспериментов полезно держать открытыми три окна.

**Фоновая нагрузка**, чтобы видеть долю ошибок глазами клиента ([loadtest.md](loadtest.md)):

```bash
k6 run -e RATE=10 deploy/loadtest/k6.js
```

**Поды:**

```bash
kubectl get pods -n team3-ns -w
```

**Состояние circuit breaker в gateway:**

```bash
kubectl port-forward -n team3-ns deploy/ytmp3-gateway 8080:8080
```

```bash
while true; do curl -s localhost:8080/metrics | grep '^ytmp3_jobs_circuit_breaker_state'; sleep 2; done
```

Значения `ytmp3_jobs_circuit_breaker_state`: `0` — закрыт, `1` — полуоткрыт, `2` — открыт.

Запуск эксперимента и уборка после него:

```bash
kubectl apply -f deploy/chaos/01-jobs-pod-kill.yaml
```

```bash
kubectl delete -f deploy/chaos/01-jobs-pod-kill.yaml
```

## 1. Убийство одного пода jobs — `01-jobs-pod-kill.yaml`

**Что ломаем.** PodChaos `pod-kill`, `mode: one`. Под удаляется мгновенно, без graceful shutdown.

**Гипотеза.** Клиенты почти не замечают сбоя:
- Вторая реплика продолжает отвечать: у jobs 2–3 реплики и PDB `minAvailable: 1`.
- gateway балансирует gRPC по подам (`round_robin` через headless Service). Убитое соединение
  он исключает, а упавшие вызовы повторяет на живом поде.
- Deployment создаёт новый под. Трафик на него пойдёт только после ответа SERVING
  в gRPC readiness probe.

**Как проверить:**
- k6: `http_req_failed` близко к 0;
- circuit breaker остаётся в `0`;
- в `kubectl get pods` появляется новый под jobs.

## 2. Убийство downloader во время конвертации — `02-downloader-pod-kill.yaml`

**Что ломаем.** PodChaos `pod-kill`, `mode: all`: убиваются все поды воркера.

**Порядок:**
1. Создать задачу на длинное видео (3–5 минут) через сайт.
2. Дождаться прогресса 20–50%.
3. Применить манифест.

**Гипотеза.** Задача не теряется и завершается:
- Воркер коммитит offset в Kafka только после обработки сообщения. Незакоммиченное сообщение
  достаётся новому поду.
- Обработка идемпотентна: ключ объекта в S3 детерминирован (`mp3/<video>_<bitrate>.mp3`),
  а повторные события статуса jobs применяет без порчи задачи.
- Прогресс на сайте может откатиться назад, но в конце задача становится `completed`.

**Как проверить:**

```bash
kubectl logs -n team3-ns deploy/ytmp3-downloader -f
```

В логах нового пода видна повторная обработка того же `job_id`, файл скачивается.

## 3. Отказ всех подов jobs на 90 секунд — `03-jobs-pod-failure.yaml`

**Что ломаем.** PodChaos `pod-failure`, `mode: all`. Контейнеры jobs заменяются на «пустые»,
и сервис полностью недоступен.

**Гипотеза.** Срабатывают circuit breaker и fallback в gateway:
- После 5 неудачных вызовов подряд breaker открывается (`2`). gateway перестаёт ждать таймауты
  и сразу отвечает `503` с `Retry-After`, то есть деградирует быстро и не копит очереди.
- `GET /api/v1/jobs/{id}` по уже известной задаче отвечает `200` из локального кэша gateway
  с полем `"stale": true` и заголовком `X-Fallback: cache`. На сайте статус задачи не пропадает.
- После эксперимента breaker переходит в полуоткрытое состояние (`1`) через `BREAKER_OPEN_TIMEOUT`
  (15 с). При удачных пробных запросах он закрывается (`0`).

**Как проверить.** Нужны токен и id задачи этого токена: создай задачу до эксперимента.

```bash
TOKEN=$(curl -s -X POST https://team3.kubepractice.ru/api/v1/auth/token | jq -r .token)
```

```bash
curl -s -X POST -H "Authorization: Bearer $TOKEN" -d '{"url":"https://www.youtube.com/watch?v=jNQXAC9IVRw","bitrate":128}' https://team3.kubepractice.ru/api/v1/jobs | jq -r .id
```

Во время эксперимента:

```bash
curl -si -H "Authorization: Bearer $TOKEN" https://team3.kubepractice.ru/api/v1/jobs/<id> | grep -iE 'HTTP/|x-fallback|stale'
```

- в k6 доля ошибок растёт на время эксперимента и возвращается к 0 после него;
- метрика breaker проходит `0 → 2 → 1 → 0`.

## 4. Задержка сети Kafka — `04-kafka-network-delay.yaml`

**Что ломаем.** NetworkChaos `delay` на 400±100 мс для всего исходящего трафика пода Kafka,
2 минуты. Задержка меньше таймаута проб (1 с), чтобы проверялась именно деградация, а не
перезапуск брокера.

**Гипотеза:**
- Создание задач замедляется: публикация в Kafka ждёт подтверждения `acks=all`.
  Ошибок нет: таймауты клиента gateway и ретраи покрывают задержку.
- Прогресс конвертации на сайте обновляется рывками.
- Сообщения не теряются, KEDA не сходит с ума: отставание (lag) растёт и потом рассасывается.

**Как проверить:**
- Задачи, созданные во время эксперимента, завершаются.
- В k6 растёт `http_req_duration` на `POST /api/v1/jobs`, а не `http_req_failed`.

## 5. Потеря связи jobs с S3 — `05-jobs-s3-loss.yaml`

**Что ломаем.** NetworkChaos `loss` 100% на трафик подов jobs к `s3.regru.cloud`, 2 минуты.

**Гипотеза:**
- Вызовы, которым нужен S3, возвращают `Unavailable`. gateway повторяет их, затем открывает
  breaker и отдаёт задачи из кэша (как в эксперименте 3).
- После 3 неудачных проверок S3 подряд (~45 с) jobs сам переводит readiness в NOT_SERVING.
  Kubernetes снимает поды с трафика, но не перезапускает их: liveness проверяет отдельный
  сервис `liveness`, который от S3 не зависит.
- После снятия сбоя поды снова становятся Ready без рестарта.

**Как проверить:**

```bash
kubectl get pods -n team3-ns -l app.kubernetes.io/name=jobs -w
```

READY меняется `1/1 → 0/1 → 1/1`, а RESTARTS остаётся `0`.

# Безопасность: RBAC и секреты

## RBAC

Права разграничены на четырёх уровнях: Kubernetes API для сервисов, Kubernetes API для команды,
Argo CD и OpenBao. Для пользователей приложения — свой уровень, JWT.

### Сервисы → Kubernetes API: нет прав

Ни одному сервису не нужен Kubernetes API, поэтому по принципу наименьших привилегий у них
нет никаких прав:
- у каждого сервиса свой `ServiceAccount`: `ytmp3-gateway`, `ytmp3-jobs`, `ytmp3-downloader`,
  `ytmp3-kafka` ([serviceaccounts.yaml](../deploy/helm/ytmp3/templates/serviceaccounts.yaml));
- ни один ServiceAccount не привязан ни к одной `Role`/`ClusterRole`;
- `automountServiceAccountToken: false` и у ServiceAccount, и у пода: токен API в контейнер
  не монтируется. Даже при взломе контейнера с ним нечем ходить в API.

Проверка, что токена в подах нет (вывод должен быть пустым):

```bash
kubectl get pods -n team3-ns -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.spec.containers[*].volumeMounts[*].mountPath}{"\n"}{end}' | grep serviceaccount
```

### Команда → Kubernetes API: только свой namespace

```bash
kubectl auth can-i --list -n team3-ns
```

```bash
kubectl auth can-i create rolebindings -n team3-ns
```

```bash
kubectl auth can-i get pods -n default
```

Ожидается `no` в последних двух командах.

### Argo CD: проект `team3`

Приложение `team3-ytmp3` живёт в AppProject `team3`. Проект ограничивает:
- **источник** — репозитории организации;
- **назначение** — только namespace `team3-ns`;
- **типы ресурсов** — deny list запрещает кластерные ресурсы, `Role`/`RoleBinding`,
  `NetworkPolicy`, `ResourceQuota`, `LimitRange`, `SecretStore` и ресурсы самого Argo CD.

### Приложение: JWT

- Каждый браузер получает анонимный JWT (HS256, срок 7 дней). Ключ подписи хранится в OpenBao.
- Все задачи привязаны к `sub` токена. jobs проверяет владельца в каждом gRPC-вызове,
  поэтому чужую задачу нельзя ни посмотреть, ни скачать: ответ `404`.
- gateway проверяет алгоритм, издателя и срок действия токена. `alg: none` и чужие ключи
  отклоняются.

## Секреты

| Секрет | Где хранится | Как попадает в под |
|---|---|---|
| ключи S3 | OpenBao `ytmp3-s3` | ExternalSecret → Secret `ytmp3-s3` → env `S3_ACCESS_KEY`, `S3_SECRET_KEY` |
| ключ JWT | OpenBao `ytmp3-gateway` | ExternalSecret → Secret `ytmp3-gateway` → env `JWT_SECRET` |
| cookies YouTube (опц.) | OpenBao `ytmp3-youtube` | ExternalSecret → Secret → файл, read-only |
| доступ к GHCR | OpenBao, SecretStore `ghcr` | `imagePullSecrets: ghcr-secret` |

## Защита подов

- `runAsNonRoot`, `readOnlyRootFilesystem` (кроме Kafka, которой нужна запись в каталог данных);
- `allowPrivilegeEscalation: false`, `capabilities: drop [ALL]`, `seccompProfile: RuntimeDefault`;
- образы gateway и jobs — distroless, без shell и пакетного менеджера;
- лимиты ресурсов у каждого контейнера (их требует политика кластера).

## Защита на входе

- HTTPS завершается на Envoy Gateway (сертификат `*.kubepractice.ru`), gateway выставляет HSTS;
- строгий CSP, `X-Frame-Options: DENY`, `nosniff`, `no-referrer`;
- ограничение частоты создания задач и выдачи токенов по IP (1 запрос/с, всплеск 10);
- принимаются только ссылки на YouTube: защита от SSRF через yt-dlp.

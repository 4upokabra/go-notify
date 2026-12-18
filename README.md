# go-notify

[![CI](https://github.com/4upokabra/go-notify/actions/workflows/ci.yml/badge.svg)](https://github.com/4upokabra/go-notify/actions/workflows/ci.yml)

Сервис уведомлений на Go.
- Читает события из Kafka (просмотры и клики видео, в формате [event-ingest](https://github.com/4upokabra/event-ingest)).
- По подпискам пользователей отправляет уведомления в Telegram или на webhook.
- Подписки управляются через REST и gRPC.
- Деплоится Helm-чартом, в CI ставится в настоящий Kubernetes (kind).

**Стек:** Go 1.23, chi, gRPC + protobuf (buf), pgx + PostgreSQL, goose, segmentio/kafka-go, OpenTelemetry, Prometheus, testcontainers-go, golangci-lint, Docker (distroless), Helm, kind.

## Архитектура

```mermaid
flowchart LR
    K[(Kafka<br/>events, 6 партиций)] -->|FetchMessage| C[consumer<br/>воркер на партицию]
    C --> P[processor]
    P -->|подписки видео| DB[(Postgres)]
    P -->|claim: UNIQUE event+sub| DB
    P -->|retry + jitter| T[Telegram Bot API]
    P -->|HMAC-подпись| W[webhook]
    P -->|после N попыток| DLQ[(events.dlq)]
    C -->|commit после обработки| K
    API[REST :8080<br/>gRPC :9090] --> DB
```

Как обрабатывается одно событие:
1. **Чтение.** Партиция всегда обрабатывается одним воркером (`partition % workers`). Сообщения партиции идут по порядку, поэтому коммит offset-а никогда не перепрыгивает необработанное сообщение. Параллелизм равен `min(воркеров, партиций)`.
2. **Подписки** видео, которым нужен этот тип события. До 4 отправок параллельно (`errgroup.SetLimit`).
3. **Идемпотентность.** `INSERT … ON CONFLICT (event_id, subscription_id)` возвращает статус существующей записи. Kafka доставляет at-least-once, но уже отправленное повторно не уходит.
4. **Отправка с ретраями.** Экспоненциальная задержка и full jitter. Ошибки 408/429/5xx/сеть ретраятся, остальные 4xx нет. Webhook подписывается HMAC-SHA256 и несёт `Idempotency-Key`.
5. **После последней попытки** запись уходит в DLQ-топик, и только потом ставится статус `failed`.
6. **Ошибка базы** — это ошибка инфраструктуры: сообщение не коммитится и обрабатывается снова с паузами.
7. **Graceful shutdown.** SIGTERM:
   1. gRPC health переходит в NOT_SERVING;
   2. HTTP и gRPC дообслуживают запросы;
   3. консьюмер перестаёт читать, а сообщения в работе получают grace period;
   4. незавершённые сообщения остаются незакоммиченными и придут после рестарта.

## Запуск

```bash
docker compose up -d --build     # Postgres, Kafka (KRaft), Jaeger, go-notify, webhook-приёмник
make demo                        # 10 подписок, 500 событий, проверка доставки
```

```bash
# REST
curl localhost:8080/v1/subscriptions -d '{"user_id":"u1","video_id":"video_1","event_types":["view"],"channel":"webhook","target":"http://webhook-sink:8090/hook"}'
curl 'localhost:8080/v1/subscriptions?user_id=u1&page_size=20'

# gRPC (reflection включён)
grpcurl -plaintext -d '{"user_id":"u1"}' localhost:9090 notify.v1.SubscriptionService/ListSubscriptions
```

- Трейсы событий видны в Jaeger (`localhost:16686`): цепочка `producer → consumer → notify.send → HTTP`, потому что контекст едет в заголовках Kafka.
- Метрики отдаются на `localhost:8080/metrics`: исходы доставок, попытки, DLQ, лаг консьюмера.

**Kubernetes одной командой** (нужны Docker, kind, kubectl, helm):

```bash
make deploy        # kind-кластер, образ, Postgres/Kafka, helm upgrade --install
make kind-demo     # подписки, 300 событий, rolling update, helm rollback
```

Разработка: `make test` (юнит, `-race`), `make test-integration` (testcontainers, нужен Docker), `make cover`, `make bench`, `make lint`, `make proto`.

## Результаты

Всё снято в GitHub Actions.

**Тесты.** Покрытие `internal/...` — **85.8%**: юнит-тесты плюс интеграционные на testcontainers. CI падает, если покрытие меньше 70%. Все тесты идут с `-race`.
- E2E на настоящих Kafka и Postgres:
  - 20 событий плюс 5 дублей от producer, 3 подписчика;
  - приёмник отвечает 503 на каждый четвёртый вызов;
  - итог — 60 доставок, **каждая ровно один раз**.
- Консьюмер на fake-reader:
  - коммиты по порядку внутри партиции при 3 воркерах и 4 партициях;
  - битое сообщение уходит в DLQ и коммитится;
  - ошибка базы ретраится;
  - при shutdown падающее сообщение не коммитится.

**Бенчмарки** (`go test -bench`, AMD EPYC 7763, 4 vCPU):

| Бенчмарк | Время | Память |
|---|---|---|
| `BenchmarkHandle`: событие → 10 подписчиков (store и sender в памяти) | 75 мкс/op | 19 KB, 162 allocs |
| `BenchmarkSign`: HMAC-SHA256 подпись webhook | 0.78 мкс/op | 728 B, 10 allocs |
| `BenchmarkDelay`: расчёт паузы ретрая | 11 нс/op | 0 allocs |

**Kubernetes (kind) в CI** ([docs/kind/](docs/kind/)):

```
NAME                           READY   STATUS    RESTARTS   AGE
go-notify-658f498c86-n5d5c     1/1     Running   0          20s
kafka-85cf5fdd46-c4xzr         1/1     Running   0          32s
postgres-6f9dbd6946-2fwgw      1/1     Running   0          32s
webhook-sink-db8845998-7mwsv   1/1     Running   0          32s
```

- 300 событий через Kafka дали **300 уникальных доставок**. 374 вызова = 300 успешных + 74 повтора после намеренных 503 приёмника. Все подписи валидны.
- `helm upgrade` (2 реплики, новый шаблон пода) прошёл как rolling update: новые поды стали Ready раньше, чем ушли старые (`maxUnavailable: 0`). После этого `helm rollback`:

```
REVISION  STATUS      DESCRIPTION
1         superseded  Install complete
2         superseded  Upgrade complete
3         deployed    Rollback to 1
```

Две ошибки, которые нашёл этот job (по каждой есть PR):
- в distroless-образе пользователь был задан именем, и `runAsNonRoot` не давал запустить под (`CreateContainerConfigError`);
- автосоздание топика гонялось с первой записью producer-а.

## Helm-чарт

[deploy/helm/go-notify](deploy/helm/go-notify):
- **Deployment**:
  - RollingUpdate `maxSurge: 1, maxUnavailable: 0`;
  - пробы startup, liveness (`/healthz`) и readiness (`/readyz` пингует базу);
  - non-root, read-only FS;
  - `checksum/config` в аннотациях: смена ConfigMap или Secret перекатывает поды.
- **Service** (http и grpc), **ConfigMap**, **Secret** (или `existingSecret` для External Secrets или Vault).
- **HPA** и **PodDisruptionBudget**.
- `values-dev.yaml` для kind; `values-prod.yaml` — 3 реплики, HPA 3…6 (больше, чем партиций, не нужно), PDB `minAvailable: 2`.

## Что бы улучшил дальше

- **Transactional outbox** вместо «отправить, потом записать статус». Сейчас при падении между отправкой и `MarkSent` возможен повтор, поэтому у webhook есть `Idempotency-Key`.
- **Параллелизм внутри партиции**: обработка по ключу (video_id) с отслеживанием минимального незавершённого offset-а. Так одна партиция использует несколько воркеров.
- **Rate limit на Telegram** (30 сообщений/с на бота) и учёт `retry_after` из ответа 429.
- **Отложенная очередь ретраев** (retry-топики с задержкой) вместо пауз внутри воркера. Сейчас долгий ретрай держит партицию (head-of-line blocking).
- **Автомасштабирование по лагу** консьюмера (KEDA), а не по CPU.
- **Kafka в kind через Strimzi** и Postgres через оператор (CloudNativePG) вместо простых манифестов.

## К собесу

Горутины и каналы, context, race conditions и `-race`, интерфейсы, обработка ошибок, устройство Helm-чарта, rolling update и откат: [docs/INTERVIEW.md](docs/INTERVIEW.md).

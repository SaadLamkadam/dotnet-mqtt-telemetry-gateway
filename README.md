# DotNet MQTT Telemetry and Integration Gateway

[![CI](https://github.com/SaadLamkadam/dotnet-mqtt-telemetry-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/SaadLamkadam/dotnet-mqtt-telemetry-gateway/actions/workflows/ci.yml)

Reference ASP.NET Core (.NET 10 / C#) backend service demonstrating six production patterns used across multi-site IoT telemetry and regulated enterprise integration pipelines, with zero third-party runtime bloat:

- **Token-bucket rate limiting and RFC 7807 `ProblemDetails`** (`429 Too Many Requests`, `Retry-After: 10`, `application/problem+json`).
- **Strict per-site tenant isolation** enforced via `X-Tenant-Site` validation across ingestion, alert queries, DLQ queries, and batch exports.
- **Idempotent ingestion** (`IdempotencyStore`) to suppress duplicate deliveries from at-least-once MQTT brokers, ESB queues, or webhook retries.
- **W3C `traceparent` tracing and Prometheus `/metrics`** (`ActivitySource`, `X-Trace-Id` response header, lock-free `Interlocked` counters).
- **Transient dropout alert triage** (`ThresholdAlertEvaluator`) requiring consecutive threshold breaches before emitting alerts.
- **Bounded channel with exponential backoff retry and dead-letter queue** (`DeadLetterStore`, `ITelemetrySink`) plus **atomic SHA-256 MFT outbox exports** (`AtomicOutboxWriter`).

## Architecture

```mermaid
flowchart LR
  A["MQTT / ESB / Webhook"] --> B["Token-Bucket Rate Limiter (429 RFC 7807)"]
  B --> C["Tenant & Payload Gate (400/403 RFC 7807)"]
  C --> D["W3C Trace & Idempotency Store"]
  D --> E["Consecutive-Breach Evaluator"]
  D --> F["Bounded Channel Queue"]
  F --> G["Retry (Exp Backoff + Jitter) -> ITelemetrySink"]
  G -->|"Exhausted"| H["Dead-Letter Queue (GET /dlq)"]
  E --> I["GET /api/v1/sites/{siteId}/alerts"]
  E --> J["POST /api/v1/exports/{siteId}/snapshot"]
  J --> K["Atomic .tmp -> Rename + SHA-256 Manifest"]
  D --> L["GET /metrics (Prometheus)"]
```

## Endpoints

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/health` | Readiness, version, queue depth, and DLQ depth |
| `GET` | `/metrics` | Prometheus exposition counters and queue gauges |
| `GET` | `/api/v1/rules` | Configured consecutive-breach alert rules |
| `POST` | `/api/v1/telemetry/ingest` | Validate, trace, deduplicate, evaluate alerts, and enqueue |
| `GET` | `/api/v1/sites/{siteId}/alerts` | List threshold alerts isolated by tenant site |
| `GET` | `/api/v1/sites/{siteId}/dlq` | Inspect dead-lettered readings isolated by tenant site |
| `POST` | `/api/v1/exports/{siteId}/snapshot` | Write atomic MFT batch export and SHA-256 manifest |

## Build and Test

```bash
dotnet build -c Release
dotnet test -c Release --nologo
```

## Verified Execution Receipts

1. **Duplicate Suppression (`POST /api/v1/telemetry/ingest`):**

```json
{
  "status": "duplicate_suppressed",
  "messageId": "dup-001",
  "duplicate": true,
  "alertTriggered": false,
  "alertId": null
}
```

2. **Rate-Limit Rejection (`HTTP 429`, `Retry-After: 10`, `application/problem+json`):**

```json
{
  "type": "https://httpstatuses.com/429",
  "title": "Too Many Requests",
  "status": 429,
  "detail": "Per-site ingestion token bucket exhausted. Retry after backoff.",
  "instance": "/api/v1/telemetry/ingest"
}
```

3. **Prometheus Metrics (`GET /metrics`):**

```text
telemetry_ingest_accepted_total 14
telemetry_ingest_duplicates_total 1
telemetry_ingest_rate_limited_total 1
telemetry_dlq_routed_total 1
```

## Testcontainers PostgreSQL Swap Contract

`TelemetryBackgroundWorker` depends on the minimal `ITelemetrySink` interface. To swap from the zero-dependency in-memory `LoggingTelemetrySink` to PostgreSQL in multi-node production:

1. Implement `EfCoreTelemetrySink : ITelemetrySink` backed by Npgsql and a unique index on `(SiteId, MessageId)`.
2. Register it in `Program.cs` (`builder.Services.AddSingleton<ITelemetrySink, EfCoreTelemetrySink>()`).
3. Run ephemeral integration tests in CI using `Testcontainers.PostgreSql` so migrations and unique constraints execute against a real database container.

## Run with Docker Compose

```bash
docker compose up --build
```

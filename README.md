# DotNet MQTT Telemetry and Integration Gateway

[![CI](https://github.com/SaadLamkadam/dotnet-mqtt-telemetry-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/SaadLamkadam/dotnet-mqtt-telemetry-gateway/actions/workflows/ci.yml)

Reference ASP.NET Core (.NET 10 / C#) backend service demonstrating production patterns used across multi-site IoT telemetry and regulated enterprise integration pipelines:

- **Idempotent ingestion** (`IdempotencyStore`) to suppress duplicate deliveries from at-least-once MQTT brokers, ESB queues, or webhook retries.
- **Transient dropout alert triage** (`ThresholdAlertEvaluator`) requiring consecutive threshold breaches before emitting alerts, cutting noisy manual triage.
- **Strict per-site tenant isolation** enforced via `X-Tenant-Site` validation across ingestion, alert queries, and batch exports.
- **Bounded asynchronous ingestion queue** (`System.Threading.Channels`) consumed by a `BackgroundService` with `CancellationToken` propagation.
- **Atomic managed file transfer (MFT) outbox exports** (`AtomicOutboxWriter`) using temporary file write-then-rename alongside SHA-256 manifest checksums so downstream consumers never read partial files.

## Architecture

```mermaid
flowchart LR
  A["MQTT / ESB / Webhook"] --> B["POST /api/v1/telemetry/ingest"]
  B --> C["Tenant & Payload Gate"]
  C --> D["Idempotency Store"]
  D --> E["Threshold Alert Evaluator"]
  D --> F["Bounded Channel Queue"]
  F --> G["Background Worker"]
  E --> H["GET /api/v1/sites/{siteId}/alerts"]
  E --> I["POST /api/v1/exports/{siteId}/snapshot"]
  I --> J["Atomic File + SHA-256 Manifest"]
```

## Endpoints

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/health` | Readiness and ingestion queue depth check |
| `POST` | `/api/v1/telemetry/ingest` | Validate, deduplicate, evaluate alerts, and enqueue reading |
| `GET` | `/api/v1/sites/{siteId}/alerts` | List threshold alerts isolated by tenant site |
| `POST` | `/api/v1/exports/{siteId}/snapshot` | Write atomic MFT batch export and SHA-256 manifest |

## Build and Test

```bash
dotnet build -c Release
dotnet test --nologo
```

## Run with Docker Compose

```bash
docker compose up --build
```

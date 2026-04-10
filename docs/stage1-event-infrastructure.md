# Stage 1 — Event Infrastructure & Ingestion

## Dependencies
- runtime: `pydantic>=2.8,<3` (resolved 2.14.x). SQLite uses the standard library; no queue or HTTP dependency.
- dev: `pytest`, `pytest-asyncio`, `hypothesis`.
- not installed yet: `langgraph` (1.3.0, python >=3.11, pydantic >=2.7.4) arrives in Stage 5/7; `instructor` (1.18.0, pydantic >=2.8,<3) arrives in Stage 4. Both are compatible with the pydantic range above.

## Layers
- `core`: `NormalizedEvent`, status enums, errors, and ports (`EventStore`, `EventQueue`, `PlatformAdapter`). No infrastructure imports.
- `application`: `IngestionService`, `EventProcessor`, `ReplayService`, `Runtime` wiring.
- `infrastructure`: `SqliteEventStore`, `InMemoryEventQueue`.
- `integrations`: `WebhookAdapter`. Future Discord/Telegram/Slack adapters implement `PlatformAdapter` and only produce `NormalizedEvent`.
- `apps`: `scos` CLI (`ingest`, `list`, `replay`, `requeue`).

## Event identity and idempotency
- Identity key: `source_platform + workspace_id + source_event_id`, enforced by a UNIQUE constraint and `INSERT ... ON CONFLICT DO NOTHING`. The internal `event_id` (uuid) is assigned on first insert and never changes.
- Missing source event id: the adapter derives `synthetic:<sha256>` from channel, sender, event type, utc timestamp and content, and sets `provenance.source_event_id_synthetic=true`. Identical redeliveries collapse; two genuinely distinct messages with identical sender, channel, content and timestamp also collapse. This is a known trade-off.
- Same key with a different payload hash: the original record stays authoritative, nothing is enqueued, `payload_conflict=true` is returned and logged.

## Delivery semantics
- At-least-once with idempotent consumers; no exactly-once claim. Handlers must use `ProcessingContext.idempotency_key` for side effects.
- Ingest persists first (single transaction), then enqueues. Only newly created events are enqueued.
- The database is the source of truth; the in-memory queue is a cache of work. On `start()` all `pending` and interrupted `processing` rows are re-enqueued, so a crash between persist and enqueue, or mid-processing, is recovered.
- `claim` moves `pending -> processing` atomically and increments `attempts`; a stale or duplicate queue message finds nothing to claim and is dropped.
- Failure: retry in the same worker with exponential backoff (`retry_base_delay_seconds`, capped by `retry_max_delay_seconds`) until `max_attempts`, then `dead_letter` with `last_error`. `requeue_dead_letter` resets attempts and re-enqueues.
- Shutdown: stop claiming, finish in-flight handlers within `shutdown_timeout_seconds`, then cancel and release the event to `pending` without consuming an attempt. Queued and backing-off events stay `pending` and are recovered on next start.

## Replay
- A replay is a `replay_runs` row with its own `replay_id`, status, attempts and dead-letter state. The original event row is not modified.
- The handler sees `replay_id` and an idempotency key suffixed with `:replay:<id>`, so the original and replay executions are distinguishable. Only finished events can be replayed. Whether a replay causes side effects is the handler's decision based on `is_replay`.

## Workspace isolation
Every store read, claim, replay and requeue is scoped by `workspace_id`; a mismatching workspace behaves as not found. The only cross-workspace operation is startup recovery, which re-enqueues messages that carry their own workspace id.

## Known limitations
- Single process only: SQLite with one connection guarded by a lock, in-process queue, retry backoff holds a worker.
- No HTTP receiver yet; the webhook adapter is invoked through `IngestionService` or the CLI.
- No retention, redaction or authentication yet (later stages).
- Queue backpressure blocks `ingest` when the bounded queue is full.

## Security and observability (basic)
- Webhook authenticity: `WebhookAdapter.normalize_signed` verifies `sha256=<hmac>` over the raw body with `SCOS_WEBHOOK_SECRET` using constant-time comparison; missing secret, missing or wrong signature raise `InvalidSignature` and nothing is persisted. The secret is excluded from settings repr. All payload content is treated as untrusted data.
- Logging: JSON lines on stderr via `infrastructure/logging.py`; processing logs carry `event_id`, `workspace_id`, `attempt`, outcome and a `correlation_id` (event id, or replay id for replays). Message content is never logged. Metrics and tracing (OpenTelemetry) are deferred.

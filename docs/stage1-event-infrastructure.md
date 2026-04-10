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

## Stage 2 (initial) — context reconstruction
- Conversation identity is derived deterministically from source metadata: `thread:<platform>:<channel>:<thread>` when `thread_id` exists, otherwise `channel:<platform>:<channel>` (kind `channel`, i.e. a channel timeline, not a claimed thread). `conversation_id` is a hash of workspace + key, so it is identical across rebuilds and databases. Events are never merged into a conversation based on guesses.
- Explicit relations come only from attributes `reply_to` and `target_event_id` (source event ids). They live in `event_relations`, are resolved within the same workspace and platform, stay unresolved (`target_event_id` null) until the target arrives, and are ignored when self-referencing.
- Order is by occurrence time (utc), then `source_event_id`, then `event_id`; ingestion time never affects order, so out-of-order and late events slot into place. `received_at` is kept and exposed as `ingestion_lag_seconds`.
- Context tables (`conversations`, `conversation_events`, `event_relations`, `context_checkpoints`) are a derived index in the same SQLite file; original events are never modified. Indexing is `INSERT ... ON CONFLICT DO NOTHING` per event, so duplicates, replays and rebuilds change nothing. `ContextService.sync` catches up from a per-workspace `seq` checkpoint; `rebuild` resets the checkpoint and is a no-op when the index is complete.
- The default runtime handler indexes each processed event; a custom handler can leave indexing to `sync`.
- Retrieval: `get_conversation`, `conversation_of`, `around` (by count), `around_time` (by duration), `window`, `recent`, `list_conversations`; CLI `scos context sync|conversations|show|around`.
- Limitations: no cross-thread conversation merging, no content-based relation inference, `recent` and `around` are bounded to 1000 entries, relations are only read from the two attribute keys.

## Stage 2 (complete) — intelligence pipeline
Flow per processed event (the default runtime handler): persisted event → context index and retrieval (`around`, 20 preceding) → noise filter → routing decision → extraction → pydantic draft validation → evidence verification → `coordination_candidates`. Results are keyed by `(workspace, event, pipeline_version)`; a stored result short-circuits reprocessing, so retries, replays and duplicate deliveries never duplicate derived rows. A provider exception leaves nothing stored and flows through the Stage 1 retry and dead-letter path; `requeue_dead_letter` recovers it.
- Noise filter (`application/noise.py`): structural (deleted, reaction, no inline content), whitespace, identical repeat by the same sender earlier in the conversation, bare acknowledgements, and near-empty text. Any actionable cue (task, commitment, risk, decision, question mark) or explicit relation attribute keeps an event. Verdict and reason are stored in `pipeline_results`; events are never discarded.
- Routing (`application/routing.py`): fixed rules, not learned. Eligibility by task type, `allowed_providers`, `require_deterministic`, max complexity (length and context size) and availability; first eligible in configured order wins, otherwise `rule_based`. If constraints exclude every provider the event fails and is retried/dead-lettered rather than violating the constraint. The decision and reasons are persisted.
- Extraction (`application/extraction.py`): `RuleBasedExtractor` is the only shipped provider. It is keyword and pattern matching for Indonesian and English cues, not language understanding and not an LLM. `ExtractionProvider` is the boundary for a real model; none is configured or tested against a real model. `score` is a fixed rule value, uncalibrated.
- Contracts (`core/intelligence.py`): task, commitment, risk, decision and follow-up question drafts with evidence spans, `direct` or `inferred` basis, severity, and explicit uncertainty flags (missing owner or deadline, ambiguous deadline, hedged language, conflicting evidence, interpretation required).
- Verification (`application/verification.py`): rejects unknown source or evidence events (queries are workspace-scoped, so cross-workspace references are not found), evidence outside the source conversation, quotes not present in the event, direct basis that cites another event, and evidence missing the source. Inferred basis, uncertainty flags or low score give `needs_review`; only fully supported direct candidates are `verified`. Reasons are stored.
- CLI: `scos intel run|results|candidates`.
- Limitations: duplicate detection is relative to events preceding in occurrence order at processing time; reply-based inference needs a resolved `reply_to` to a task-like message; verification proves quotes exist, not that the interpretation is right.

## Stage 3 (complete) — decision and execution

Flow: coordination candidates → policy evaluation → decision registry → human review or autonomous eligibility → authorization → controlled execution → audit and follow-up.

- Registry: one decision per candidate (unique on workspace and candidate). A candidate only ever becomes `PROPOSED`. Transitions are an explicit table (`core/decisions.py`); every transition is stored with actor, reason, timestamp and version. Approvals carry the expected version, so stale approvals are refused; a repeated approval by the same actor is a no-op, by another actor `DuplicateApproval`.
- Policy: `AUTO_ELIGIBLE`, `REQUIRES_REVIEW`, `BLOCKED`. Extraction score, evidence status and execution eligibility are stored separately. A score only counts when the provider is listed in `SCOS_POLICY_CALIBRATED_PROVIDERS` (empty by default, so `rule_based` is never auto eligible). Auto eligibility also needs an action listed in `SCOS_POLICY_AUTO_ACTION_TYPES`, a verified direct candidate without uncertainty, and a low impact, internal, reversible action. High impact, external or irreversible actions always require a human.
- RBAC: roles viewer, proposer, reviewer, approver, executor, admin per workspace. Permission checks run inside the same transaction as the state change. No role means denied; `system:` identities hold no roles and are limited to policy auto approval, expiry and autonomous execution. The first admin is created by `scos access bootstrap` and only while the workspace has none.
- Execution: action allowlist (`ActionRegistry`), one stable execution key per decision (`exec:<decision_id>`), attempts persisted, lease for crash recovery, timeout, success only when the adapter confirms. Before every execution the evidence quotes, candidate, policy, approver permission and expiry are revalidated. The only adapter shipped is a local ledger (`work_items` table); no external integration exists.
- Follow-ups: `scos followups evaluate` derives suggestions deterministically (overdue, approaching, unresolved commitment, unanswered question, blocked work, decision awaiting review), deduplicated by condition key. Suggestions are stored only; nothing is sent.
- Autonomy and scheduling are driven by explicit commands (`scos decisions auto`, `scos decisions expire`, `scos followups evaluate`); there is no background scheduler.

Limitations: completion of a commitment is inferred from later messages with a completion cue; deadlines are parsed only for ISO dates, today and tomorrow (Indonesian and English); an adapter timeout leaves the real outcome unknown, so adapters must be idempotent on the execution key; roles and actor ids are supplied by the caller and not authenticated; a single process with single-file SQLite.

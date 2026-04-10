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

## Stage 4 (complete) — evaluation and production readiness

### Evaluation
- `scos eval run [--output f]` runs the real pipeline over two datasets in `evaluation/datasets/`: `conversations.jsonl` (46 cases, 53 messages; normal, noise, ambiguous, conflicting, late, duplicate, adversarial) and `malformed.jsonl` (20 payloads). Runs are deterministic (fixed clock, one worker, one workspace per case, no timings or random ids in the output); two runs are byte identical. `scos eval compare --baseline evaluation/baseline.json` diffs a fresh run against the committed baseline and exits 1 on any difference or failed scenario. The dataset sha256 is recorded in the report.
- Prediction = non rejected candidates of a message; ground truth is the `expect` block of each case. Reported: noise filter confusion, precision, recall and F1 per kind, micro and per category, with every false positive and false negative listed, evidence quote audit (independent of the verifier), cross workspace references, policy outcome distribution, malformed input accuracy, deduplication and ordering checks, the late arrival case before and after `rebuild`, and invariants (no decision advanced without a human, no execution, no ledger row, database integrity).
- `evaluation/scenarios.py` holds 12 pass or fail workflow checks (approval lifecycle, stale and concurrent approval, workspace isolation, forged identity, evidence tamper, idempotent execution, crash recovery after lease, follow-up deduplication, retry and dead letter, rebuild preserving history, stale webhook timestamp).
- Baseline (`rule_based` extractor): noise filter recall 1.0 and precision 0.787 (it is conservative by design and keeps smalltalk); extraction micro precision 0.846, recall 0.892, F1 0.868 (tp 33, fp 6, fn 4); 12 of 12 scenarios pass; 20 of 20 malformed payloads classified correctly.
- Known failures the dataset exposes: implicit commitments and tasks without cue words, a task hidden with zero width characters, a cancelled task still extracted, a rhetorical question extracted as a task, a polite request extracted as a question, and the words "approved" or "decision" in injected text producing a decision candidate (harmless: it is only a proposal needing human approval). Contradictions across messages are not detected. Ack arriving before its target is missed until `rebuild` runs (recall 0.5 to 1.0 on that case).
- Limits of this evidence: the datasets are small, written by the implementer who knew the rules, labelled by one person, and cover only the regex extractor. The numbers are not expected production accuracy. Confidence calibration is not assessed; there is no calibrated provider and policy never auto approves by default. No real language model has been executed anywhere in the project.

### Benchmark (`scos bench --events N --workers W --seed S`)
Measured once on a 4 CPU Linux container, Python 3.13, SQLite 3.53, tmp storage, 500 synthetic events, 2 workers: enqueue about 1700 events/s (p95 1.6 ms), end to end about 119 events/s including the full pipeline and decision registration, `list_decisions(1000)` 7 ms, context `around` p95 1.8 ms, follow-up evaluation of the workspace 0.34 s, 200 events retried to the dead letter in 0.83 s and recovered after a simulated crash in 1.6 s. These numbers describe this machine and synthetic traffic only; no claim is made for other hardware, larger volumes or concurrent writers. Changing `synchronous` to NORMAL improved throughput about 10% and was not adopted.

### Operational limits
- Single process, in-memory queue, one SQLite file in WAL mode with one connection per store; effectively one writer. The queue is lost on crash but every event is in the database: startup requeues unfinished events and `scos ops recover` repairs derived state. Delivery is at least once with idempotent consumers; nothing here is exactly once.
- Metrics are in-process and reset on restart; `scos ops status|health|consistency` derive durable figures from the database through a read only connection. `scos ops health` exits 0, 1 or 2 for ok, degraded, failing.
- Backup: `scos db backup --output f` (sqlite backup API, integrity checked, mode 600), `scos db restore --backup f [--force]` (validates first, moves any existing file aside), `scos db check`. `PRAGMA user_version` records schema version 4; a newer database is refused.

### Replay and rebuild data classes
- Immutable, never touched by replay or rebuild: events, decisions, transitions, audit log, policy evaluations, executions and attempts, ledger rows, role assignments.
- Rebuildable: context index, pipeline results, candidates not referenced by a decision, follow-up suggestions. `rebuild --target intelligence` never deletes a candidate a decision references; replay and rebuild never approve or execute.

### Security
- Identity: `Actor` is sealed; only `HmacTokenAuthenticator` (signed, expiring tokens, `scos auth issue`) and the system constructor create valid actors. Roles remain server side. The `Authenticator` protocol lets an identity provider replace the HMAC tokens.
- Hardened: webhook body limit and optional timestamped signatures, sanitized validation errors, log redaction and truncation, secret length validation, lease greater than timeout, reason sanitizing, evidence must stay in the decision's conversation at revalidation.
- Defects found and fixed in this stage: silent truncation of listings at 1000 rows (offset paging now), autonomous execution starving later decisions, and a crash when logging an info record with an `extra` key named `created`.
- Unresolved: freshness for webhooks is optional (off by default); the operator CLI, `access bootstrap` and `db` commands are unauthenticated and rely on filesystem and shell trust; the secret holder can mint any identity; no TLS or HTTP server exists; no IdP; no rate limiting; encryption at rest is not implemented (file mode 600 only); retention and deletion policies are not implemented.

### Production readiness
- Implemented and tested: ingestion, dedup, replay, DLQ, recovery, context, pipeline, decision lifecycle, RBAC, execution with leases, follow-up suggestions, token authentication, ops commands, backup and restore, evaluation and benchmark tooling.
- Not production ready and not claimed: no real LLM, no external action integration (only the local ledger), no scheduler, no HTTP service, no IdP, no PostgreSQL or Redis, no OpenTelemetry export, no multi-process operation, no load test beyond the figures above.

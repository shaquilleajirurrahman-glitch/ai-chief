from __future__ import annotations

import asyncio
import json
import sqlite3
import threading
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, TypeVar
from uuid import UUID

from shadow_chief_of_staff.core.decisions import (
    EXPIRABLE,
    SYSTEM_PREFIX,
    TRANSITIONS,
    Actor,
    AuditRecord,
    Decision,
    DecisionStatus,
    EvidenceRef,
    Execution,
    ExecutionAttempt,
    ExecutionStatus,
    Permission,
    PolicyEvaluation,
    PolicyOutcome,
    Role,
    Transition,
    permissions_of,
)
from shadow_chief_of_staff.core.errors import (
    AuthorizationDenied,
    DecisionNotFound,
    DuplicateApproval,
    ExecutionInProgress,
    InvalidTransition,
    StaleDecision,
)
from shadow_chief_of_staff.core.intelligence import CandidateKind
from shadow_chief_of_staff.infrastructure.logging import correlation_id

T = TypeVar("T")

SCHEMA = """
CREATE TABLE IF NOT EXISTS decisions (
    workspace_id TEXT NOT NULL,
    decision_id TEXT NOT NULL,
    candidate_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    source_event_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    action_type TEXT NOT NULL,
    description TEXT NOT NULL,
    evidence_json TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    status TEXT NOT NULL,
    version INTEGER NOT NULL,
    policy_outcome TEXT NOT NULL,
    expires_at TEXT,
    created_by TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (workspace_id, decision_id),
    UNIQUE (workspace_id, candidate_id)
);
CREATE INDEX IF NOT EXISTS idx_decisions_status ON decisions (workspace_id, status, created_at);
CREATE TABLE IF NOT EXISTS decision_transitions (
    workspace_id TEXT NOT NULL,
    decision_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    from_status TEXT,
    to_status TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    reason TEXT,
    at TEXT NOT NULL,
    version INTEGER NOT NULL,
    PRIMARY KEY (workspace_id, decision_id, seq)
);
CREATE TABLE IF NOT EXISTS policy_evaluations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    workspace_id TEXT NOT NULL,
    subject_id TEXT NOT NULL,
    stage TEXT NOT NULL,
    outcome TEXT NOT NULL,
    evaluation_json TEXT NOT NULL,
    at TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_policy_intake ON policy_evaluations (workspace_id, subject_id) WHERE stage = 'intake';
CREATE TABLE IF NOT EXISTS role_assignments (
    workspace_id TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    role TEXT NOT NULL,
    granted_by TEXT NOT NULL,
    granted_at TEXT NOT NULL,
    PRIMARY KEY (workspace_id, actor_id, role)
);
CREATE TABLE IF NOT EXISTS audit_log (
    audit_id INTEGER PRIMARY KEY AUTOINCREMENT,
    workspace_id TEXT NOT NULL,
    at TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    action TEXT NOT NULL,
    subject_type TEXT NOT NULL,
    subject_id TEXT NOT NULL,
    outcome TEXT NOT NULL,
    detail_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_audit_subject ON audit_log (workspace_id, subject_id, audit_id);
CREATE TABLE IF NOT EXISTS executions (
    workspace_id TEXT NOT NULL,
    execution_key TEXT NOT NULL,
    decision_id TEXT NOT NULL,
    status TEXT NOT NULL,
    attempts INTEGER NOT NULL,
    lease_expires_at TEXT,
    last_error TEXT,
    result_json TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (workspace_id, execution_key)
);
CREATE TABLE IF NOT EXISTS execution_attempts (
    workspace_id TEXT NOT NULL,
    execution_key TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    actor_id TEXT NOT NULL,
    status TEXT NOT NULL,
    error TEXT,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    PRIMARY KEY (workspace_id, execution_key, attempt)
);
"""


def ts(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


def parse(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value else None


def evaluation_json(evaluation: PolicyEvaluation) -> str:
    return json.dumps(
        {
            "outcome": evaluation.outcome.value,
            "action_type": evaluation.action_type,
            "extraction_score": evaluation.extraction_score,
            "score_calibrated": evaluation.score_calibrated,
            "evidence_status": evaluation.evidence_status.value,
            "findings": [{"code": item.code.value, "detail": item.detail} for item in evaluation.findings],
        }
    )


def execution_key_for(decision_id: str) -> str:
    return f"exec:{decision_id}"


class SqliteDecisionStore:
    def __init__(self, path: str) -> None:
        self._lock = threading.Lock()
        self._connection = sqlite3.connect(path, check_same_thread=False, isolation_level=None, timeout=30)
        self._connection.row_factory = sqlite3.Row
        self._connection.execute("PRAGMA journal_mode=WAL")
        self._connection.execute("PRAGMA synchronous=FULL")
        self._connection.executescript(SCHEMA)

    async def _run(self, operation: Callable[[sqlite3.Connection], T]) -> T:
        def locked() -> T:
            with self._lock:
                self._connection.execute("BEGIN IMMEDIATE")
                try:
                    result = operation(self._connection)
                except BaseException:
                    self._connection.execute("ROLLBACK")
                    raise
                self._connection.execute("COMMIT")
                return result

        result = await asyncio.to_thread(locked)
        if isinstance(result, Exception):
            raise result
        return result

    @staticmethod
    def _audit(conn, workspace_id, now, actor_id, action, subject_type, subject_id, outcome, detail=None) -> None:
        detail = dict(detail or {})
        trace = correlation_id.get()
        if trace is not None:
            detail.setdefault("correlation_id", trace)
        conn.execute(
            "INSERT INTO audit_log (workspace_id, at, actor_id, action, subject_type, subject_id, outcome, detail_json)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (workspace_id, ts(now), actor_id, action, subject_type, subject_id, outcome, json.dumps(detail)),
        )

    @staticmethod
    def _roles(conn, workspace_id: str, actor_id: str) -> frozenset[Role]:
        rows = conn.execute(
            "SELECT role FROM role_assignments WHERE workspace_id=? AND actor_id=?", (workspace_id, actor_id)
        ).fetchall()
        return frozenset(Role(row["role"]) for row in rows)

    def _denied(self, conn, workspace_id, now, actor: Actor, permission, subject_type, subject_id, action) -> Exception | None:
        if not actor.is_valid or actor.workspace_id != workspace_id or actor.is_system:
            allowed = False
        else:
            allowed = permission in permissions_of(self._roles(conn, workspace_id, actor.actor_id))
        if allowed:
            return None
        self._audit(
            conn, workspace_id, now, actor.actor_id or "?", action, subject_type, subject_id, "denied",
            {"required": permission.value},
        )
        return AuthorizationDenied(f"{actor.actor_id or '?'} lacks {permission.value} in {workspace_id}")

    def _decision(self, conn, row: sqlite3.Row) -> Decision:
        history = conn.execute(
            "SELECT * FROM decision_transitions WHERE workspace_id=? AND decision_id=? ORDER BY seq",
            (row["workspace_id"], row["decision_id"]),
        ).fetchall()
        return Decision(
            decision_id=row["decision_id"],
            workspace_id=row["workspace_id"],
            conversation_id=row["conversation_id"],
            candidate_id=row["candidate_id"],
            source_event_id=UUID(row["source_event_id"]),
            kind=CandidateKind(row["kind"]),
            action_type=row["action_type"],
            description=row["description"],
            evidence=tuple(EvidenceRef(UUID(item["event_id"]), item["quote"]) for item in json.loads(row["evidence_json"])),
            payload=json.loads(row["payload_json"]),
            status=DecisionStatus(row["status"]),
            version=row["version"],
            policy_outcome=PolicyOutcome(row["policy_outcome"]),
            expires_at=parse(row["expires_at"]),
            created_by=row["created_by"],
            created_at=parse(row["created_at"]),
            updated_at=parse(row["updated_at"]),
            history=tuple(
                Transition(
                    seq=item["seq"],
                    from_status=DecisionStatus(item["from_status"]) if item["from_status"] else None,
                    to_status=DecisionStatus(item["to_status"]),
                    actor_id=item["actor_id"],
                    reason=item["reason"],
                    at=parse(item["at"]),
                    version=item["version"],
                )
                for item in history
            ),
        )

    @staticmethod
    def _row(conn, workspace_id: str, decision_id: str):
        return conn.execute(
            "SELECT * FROM decisions WHERE workspace_id=? AND decision_id=?", (workspace_id, decision_id)
        ).fetchone()

    def _apply(self, conn, row, to: DecisionStatus, actor_id: str, reason: str | None, now: datetime) -> None:
        version = row["version"] + 1
        updated = conn.execute(
            "UPDATE decisions SET status=?, version=?, updated_at=? WHERE workspace_id=? AND decision_id=? AND version=?",
            (to.value, version, ts(now), row["workspace_id"], row["decision_id"], row["version"]),
        )
        if updated.rowcount != 1:
            raise StaleDecision(row["decision_id"])
        seq = conn.execute(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM decision_transitions WHERE workspace_id=? AND decision_id=?",
            (row["workspace_id"], row["decision_id"]),
        ).fetchone()[0]
        conn.execute(
            "INSERT INTO decision_transitions (workspace_id, decision_id, seq, from_status, to_status, actor_id, reason, at, version)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (row["workspace_id"], row["decision_id"], seq, row["status"], to.value, actor_id, reason, ts(now), version),
        )
        self._audit(
            conn, row["workspace_id"], now, actor_id, f"decision.{to.value}", "decision", row["decision_id"], "ok",
            {"from": row["status"], "reason": reason, "version": version},
        )

    async def register(
        self, decision: Decision, evaluation: PolicyEvaluation, auto_approve: bool, now: datetime
    ) -> tuple[Decision, bool]:
        def operation(conn) -> tuple[Decision, bool]:
            cursor = conn.execute(
                "INSERT INTO decisions (workspace_id, decision_id, candidate_id, conversation_id, source_event_id, kind,"
                " action_type, description, evidence_json, payload_json, status, version, policy_outcome, expires_at,"
                " created_by, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?)"
                " ON CONFLICT DO NOTHING",
                (
                    decision.workspace_id, decision.decision_id, decision.candidate_id, decision.conversation_id,
                    str(decision.source_event_id), decision.kind.value, decision.action_type, decision.description,
                    json.dumps([{"event_id": str(e.event_id), "quote": e.quote} for e in decision.evidence]),
                    json.dumps(decision.payload), DecisionStatus.PROPOSED.value, evaluation.outcome.value,
                    ts(decision.expires_at) if decision.expires_at else None, decision.created_by, ts(now), ts(now),
                ),
            )
            if cursor.rowcount != 1:
                existing = conn.execute(
                    "SELECT * FROM decisions WHERE workspace_id=? AND candidate_id=?",
                    (decision.workspace_id, decision.candidate_id),
                ).fetchone()
                return self._decision(conn, existing), False
            conn.execute(
                "INSERT INTO decision_transitions (workspace_id, decision_id, seq, from_status, to_status, actor_id, reason, at, version)"
                " VALUES (?, ?, 1, NULL, ?, ?, ?, ?, 1)",
                (decision.workspace_id, decision.decision_id, DecisionStatus.PROPOSED.value, decision.created_by,
                 "registered from candidate", ts(now)),
            )
            conn.execute(
                "INSERT INTO policy_evaluations (workspace_id, subject_id, stage, outcome, evaluation_json, at)"
                " VALUES (?, ?, 'intake', ?, ?, ?) ON CONFLICT DO NOTHING",
                (decision.workspace_id, decision.candidate_id, evaluation.outcome.value, evaluation_json(evaluation), ts(now)),
            )
            self._audit(
                conn, decision.workspace_id, now, decision.created_by, "decision.proposed", "decision",
                decision.decision_id, "ok", {"candidate_id": decision.candidate_id, "policy": evaluation.outcome.value},
            )
            row = self._row(conn, decision.workspace_id, decision.decision_id)
            if auto_approve:
                self._apply(conn, row, DecisionStatus.APPROVED, f"{SYSTEM_PREFIX}policy", "policy auto eligible", now)
                row = self._row(conn, decision.workspace_id, decision.decision_id)
            return self._decision(conn, row), True

        return await self._run(operation)

    async def record_evaluation(
        self, workspace_id: str, subject_id: str, stage: str, evaluation: PolicyEvaluation, actor_id: str, now: datetime
    ) -> bool:
        def operation(conn) -> bool:
            cursor = conn.execute(
                "INSERT INTO policy_evaluations (workspace_id, subject_id, stage, outcome, evaluation_json, at)"
                " VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
                (workspace_id, subject_id, stage, evaluation.outcome.value, evaluation_json(evaluation), ts(now)),
            )
            if cursor.rowcount == 1:
                self._audit(
                    conn, workspace_id, now, actor_id, f"policy.{stage}", "candidate", subject_id, "ok",
                    {"outcome": evaluation.outcome.value},
                )
            return cursor.rowcount == 1

        return await self._run(operation)

    async def list_evaluations(self, workspace_id: str, subject_id: str) -> list[dict[str, Any]]:
        def operation(conn) -> list[dict[str, Any]]:
            rows = conn.execute(
                "SELECT stage, outcome, evaluation_json, at FROM policy_evaluations WHERE workspace_id=? AND subject_id=? ORDER BY id",
                (workspace_id, subject_id),
            ).fetchall()
            return [{"stage": r["stage"], "outcome": r["outcome"], "at": r["at"], **json.loads(r["evaluation_json"])} for r in rows]

        return await self._run(operation)

    async def get_decision(self, workspace_id: str, decision_id: str) -> Decision | None:
        def operation(conn) -> Decision | None:
            row = self._row(conn, workspace_id, decision_id)
            return self._decision(conn, row) if row else None

        return await self._run(operation)

    async def get_decision_by_candidate(self, workspace_id: str, candidate_id: str) -> Decision | None:
        def operation(conn) -> Decision | None:
            row = conn.execute(
                "SELECT * FROM decisions WHERE workspace_id=? AND candidate_id=?", (workspace_id, candidate_id)
            ).fetchone()
            return self._decision(conn, row) if row else None

        return await self._run(operation)

    async def candidate_ids_for_event(self, workspace_id: str, event_id: UUID) -> set[str]:
        def operation(conn) -> set[str]:
            rows = conn.execute(
                "SELECT candidate_id FROM decisions WHERE workspace_id=? AND source_event_id=?",
                (workspace_id, str(event_id)),
            ).fetchall()
            return {row["candidate_id"] for row in rows}

        return await self._run(operation)

    async def list_decisions(
        self, workspace_id: str, *, status: DecisionStatus | None = None, limit: int = 100, offset: int = 0
    ) -> list[Decision]:
        def operation(conn) -> list[Decision]:
            clauses, args = ["workspace_id=?"], [workspace_id]
            if status is not None:
                clauses.append("status=?")
                args.append(status.value)
            args.extend([max(1, min(limit, 1000)), max(0, offset)])
            rows = conn.execute(
                f"SELECT * FROM decisions WHERE {' AND '.join(clauses)} ORDER BY created_at, decision_id LIMIT ? OFFSET ?",
                args,
            ).fetchall()
            return [self._decision(conn, row) for row in rows]

        return await self._run(operation)

    async def authorize(
        self, workspace_id: str, actor: Actor, permission: Permission, subject_type: str, subject_id: str, action: str, now: datetime
    ) -> None:
        def operation(conn) -> Exception | None:
            return self._denied(conn, workspace_id, now, actor, permission, subject_type, subject_id, action)

        await self._run(operation)

    async def has_permission(self, workspace_id: str, actor_id: str, permission: Permission) -> bool:
        def operation(conn) -> bool:
            if actor_id.startswith(SYSTEM_PREFIX):
                return False
            return permission in permissions_of(self._roles(conn, workspace_id, actor_id))

        return await self._run(operation)

    async def transition(
        self,
        workspace_id: str,
        decision_id: str,
        to: DecisionStatus,
        actor: Actor,
        reason: str | None,
        expected_version: int | None,
        require: Permission | None,
        now: datetime,
    ) -> Decision:
        def operation(conn) -> Decision | Exception:
            row = self._row(conn, workspace_id, decision_id)
            if row is None:
                return DecisionNotFound(decision_id)
            if require is not None:
                denial = self._denied(
                    conn, workspace_id, now, actor, require, "decision", decision_id, f"decision.{to.value}"
                )
                if denial is not None:
                    return denial
            elif not (actor.is_system and actor.workspace_id == workspace_id):
                self._audit(conn, workspace_id, now, actor.actor_id or "?", f"decision.{to.value}", "decision", decision_id, "denied", {"required": "system"})
                return AuthorizationDenied("system actor required")
            current = DecisionStatus(row["status"])
            if current is to:
                decision = self._decision(conn, row)
                last = decision.last_transition_to(to)
                if last is not None and last.actor_id == actor.actor_id:
                    return decision
                if to is DecisionStatus.APPROVED:
                    return DuplicateApproval(f"{decision_id} already approved by {last.actor_id if last else '?'}")
            if expected_version is not None and expected_version != row["version"]:
                self._audit(conn, workspace_id, now, actor.actor_id, f"decision.{to.value}", "decision", decision_id, "stale",
                            {"expected": expected_version, "actual": row["version"]})
                return StaleDecision(f"{decision_id} is at version {row['version']}, expected {expected_version}")
            if to not in TRANSITIONS[current]:
                self._audit(conn, workspace_id, now, actor.actor_id, f"decision.{to.value}", "decision", decision_id, "invalid",
                            {"from": current.value})
                return InvalidTransition(f"{current.value} -> {to.value}")
            self._apply(conn, row, to, actor.actor_id, reason, now)
            return self._decision(conn, self._row(conn, workspace_id, decision_id))

        return await self._run(operation)

    async def expire_due(self, workspace_id: str, now: datetime) -> list[str]:
        def operation(conn) -> list[str]:
            marks = ",".join("?" for _ in EXPIRABLE)
            rows = conn.execute(
                f"SELECT * FROM decisions WHERE workspace_id=? AND expires_at IS NOT NULL AND expires_at<=?"
                f" AND status IN ({marks}) ORDER BY created_at",
                (workspace_id, ts(now), *[s.value for s in EXPIRABLE]),
            ).fetchall()
            for row in rows:
                self._apply(conn, row, DecisionStatus.EXPIRED, f"{SYSTEM_PREFIX}expiry", "decision expired", now)
            return [row["decision_id"] for row in rows]

        return await self._run(operation)

    async def grant_role(self, workspace_id: str, actor: Actor, target_id: str, role: Role, now: datetime) -> bool:
        def operation(conn) -> bool | Exception:
            denial = self._denied(conn, workspace_id, now, actor, Permission.ADMINISTER, "role", target_id, "role.grant")
            if denial is not None:
                return denial
            if not target_id.strip() or target_id.startswith(SYSTEM_PREFIX):
                self._audit(conn, workspace_id, now, actor.actor_id, "role.grant", "role", target_id, "invalid", {})
                return AuthorizationDenied("invalid role target")
            cursor = conn.execute(
                "INSERT INTO role_assignments (workspace_id, actor_id, role, granted_by, granted_at) VALUES (?, ?, ?, ?, ?)"
                " ON CONFLICT DO NOTHING",
                (workspace_id, target_id, role.value, actor.actor_id, ts(now)),
            )
            if cursor.rowcount == 1:
                self._audit(conn, workspace_id, now, actor.actor_id, "role.grant", "role", target_id, "ok", {"role": role.value})
            return cursor.rowcount == 1

        return await self._run(operation)

    async def revoke_role(self, workspace_id: str, actor: Actor, target_id: str, role: Role, now: datetime) -> bool:
        def operation(conn) -> bool | Exception:
            denial = self._denied(conn, workspace_id, now, actor, Permission.ADMINISTER, "role", target_id, "role.revoke")
            if denial is not None:
                return denial
            if role is Role.ADMIN:
                admins = conn.execute(
                    "SELECT COUNT(*) FROM role_assignments WHERE workspace_id=? AND role='admin'", (workspace_id,)
                ).fetchone()[0]
                if admins <= 1:
                    self._audit(conn, workspace_id, now, actor.actor_id, "role.revoke", "role", target_id, "denied", {"reason": "last admin"})
                    return AuthorizationDenied("cannot revoke the last admin")
            cursor = conn.execute(
                "DELETE FROM role_assignments WHERE workspace_id=? AND actor_id=? AND role=?",
                (workspace_id, target_id, role.value),
            )
            if cursor.rowcount == 1:
                self._audit(conn, workspace_id, now, actor.actor_id, "role.revoke", "role", target_id, "ok", {"role": role.value})
            return cursor.rowcount == 1

        return await self._run(operation)

    async def bootstrap_admin(self, workspace_id: str, target_id: str, now: datetime) -> bool:
        def operation(conn) -> bool | Exception:
            if not target_id.strip() or target_id.startswith(SYSTEM_PREFIX):
                return AuthorizationDenied("invalid admin id")
            exists = conn.execute(
                "SELECT 1 FROM role_assignments WHERE workspace_id=? AND role='admin' LIMIT 1", (workspace_id,)
            ).fetchone()
            if exists:
                self._audit(conn, workspace_id, now, f"{SYSTEM_PREFIX}bootstrap", "role.bootstrap", "role", target_id, "denied", {})
                return AuthorizationDenied("workspace already has an admin")
            conn.execute(
                "INSERT INTO role_assignments (workspace_id, actor_id, role, granted_by, granted_at) VALUES (?, ?, 'admin', ?, ?)",
                (workspace_id, target_id, f"{SYSTEM_PREFIX}bootstrap", ts(now)),
            )
            self._audit(conn, workspace_id, now, f"{SYSTEM_PREFIX}bootstrap", "role.bootstrap", "role", target_id, "ok", {})
            return True

        return await self._run(operation)

    async def roles_of(self, workspace_id: str, actor_id: str) -> frozenset[Role]:
        return await self._run(lambda conn: self._roles(conn, workspace_id, actor_id))

    async def record_audit(
        self, workspace_id: str, actor_id: str, action: str, subject_type: str, subject_id: str, outcome: str,
        detail: dict[str, Any], now: datetime,
    ) -> None:
        await self._run(lambda conn: self._audit(conn, workspace_id, now, actor_id, action, subject_type, subject_id, outcome, detail))

    async def list_audit(self, workspace_id: str, *, subject_id: str | None = None, limit: int = 200) -> list[AuditRecord]:
        def operation(conn) -> list[AuditRecord]:
            clauses, args = ["workspace_id=?"], [workspace_id]
            if subject_id is not None:
                clauses.append("subject_id=?")
                args.append(subject_id)
            args.append(max(1, min(limit, 1000)))
            rows = conn.execute(
                f"SELECT * FROM audit_log WHERE {' AND '.join(clauses)} ORDER BY audit_id LIMIT ?", args
            ).fetchall()
            return [
                AuditRecord(r["audit_id"], r["workspace_id"], parse(r["at"]), r["actor_id"], r["action"],
                            r["subject_type"], r["subject_id"], r["outcome"], json.loads(r["detail_json"]))
                for r in rows
            ]

        return await self._run(operation)

    @staticmethod
    def _execution(row) -> Execution:
        return Execution(
            execution_key=row["execution_key"], workspace_id=row["workspace_id"], decision_id=row["decision_id"],
            status=ExecutionStatus(row["status"]), attempts=row["attempts"], lease_expires_at=parse(row["lease_expires_at"]),
            last_error=row["last_error"], result=json.loads(row["result_json"]) if row["result_json"] else None,
            created_at=parse(row["created_at"]), updated_at=parse(row["updated_at"]),
        )

    async def claim_execution(
        self, workspace_id: str, decision_id: str, actor: Actor, require: Permission | None, lease_seconds: float, now: datetime
    ) -> tuple[Execution, int | None]:
        key = execution_key_for(decision_id)

        def operation(conn) -> tuple[Execution, int | None] | Exception:
            row = self._row(conn, workspace_id, decision_id)
            if row is None:
                return DecisionNotFound(decision_id)
            if require is not None:
                denial = self._denied(conn, workspace_id, now, actor, require, "decision", decision_id, "execution.claim")
                if denial is not None:
                    return denial
            elif not (actor.is_system and actor.workspace_id == workspace_id):
                return AuthorizationDenied("system actor required")
            existing = conn.execute(
                "SELECT * FROM executions WHERE workspace_id=? AND execution_key=?", (workspace_id, key)
            ).fetchone()
            if row["status"] == DecisionStatus.EXECUTED.value and existing is not None:
                return self._execution(existing), None
            if row["status"] != DecisionStatus.APPROVED.value:
                return InvalidTransition(f"decision is {row['status']}, not approved")
            if existing is not None and existing["status"] == ExecutionStatus.SUCCEEDED.value:
                return self._execution(existing), None
            if existing is not None and existing["status"] == ExecutionStatus.RUNNING.value:
                lease = parse(existing["lease_expires_at"])
                if lease is not None and lease > now:
                    return ExecutionInProgress(decision_id)
            attempt = (existing["attempts"] if existing else 0) + 1
            lease_until = ts(now + timedelta(seconds=lease_seconds))
            if existing is None:
                conn.execute(
                    "INSERT INTO executions (workspace_id, execution_key, decision_id, status, attempts, lease_expires_at,"
                    " created_at, updated_at) VALUES (?, ?, ?, 'running', 1, ?, ?, ?)",
                    (workspace_id, key, decision_id, lease_until, ts(now), ts(now)),
                )
            else:
                conn.execute(
                    "UPDATE executions SET status='running', attempts=?, lease_expires_at=?, updated_at=? WHERE workspace_id=? AND execution_key=?",
                    (attempt, lease_until, ts(now), workspace_id, key),
                )
            conn.execute(
                "INSERT INTO execution_attempts (workspace_id, execution_key, attempt, actor_id, status, started_at)"
                " VALUES (?, ?, ?, ?, 'running', ?)",
                (workspace_id, key, attempt, actor.actor_id, ts(now)),
            )
            self._audit(conn, workspace_id, now, actor.actor_id, "execution.started", "decision", decision_id, "ok",
                        {"execution_key": key, "attempt": attempt})
            current = conn.execute(
                "SELECT * FROM executions WHERE workspace_id=? AND execution_key=?", (workspace_id, key)
            ).fetchone()
            return self._execution(current), attempt

        return await self._run(operation)

    async def finish_execution(
        self, workspace_id: str, decision_id: str, attempt: int, actor: Actor, status: ExecutionStatus,
        error: str | None, result: dict[str, Any] | None, now: datetime,
    ) -> Decision:
        key = execution_key_for(decision_id)

        def operation(conn) -> Decision:
            conn.execute(
                "UPDATE execution_attempts SET status=?, error=?, finished_at=? WHERE workspace_id=? AND execution_key=? AND attempt=?",
                (status.value, error, ts(now), workspace_id, key, attempt),
            )
            conn.execute(
                "UPDATE executions SET status=?, last_error=?, result_json=?, lease_expires_at=NULL, updated_at=? WHERE workspace_id=? AND execution_key=?",
                (status.value, error, json.dumps(result) if result is not None else None, ts(now), workspace_id, key),
            )
            row = self._row(conn, workspace_id, decision_id)
            if row["status"] == DecisionStatus.APPROVED.value:
                if status is ExecutionStatus.SUCCEEDED:
                    self._apply(conn, row, DecisionStatus.EXECUTED, actor.actor_id, "execution confirmed", now)
                else:
                    self._apply(conn, row, DecisionStatus.FAILED, actor.actor_id, f"{status.value}: {(error or '')[:200]}", now)
            else:
                self._audit(conn, workspace_id, now, actor.actor_id, "execution.late_outcome", "decision", decision_id, status.value,
                            {"decision_status": row["status"], "error": error})
            return self._decision(conn, self._row(conn, workspace_id, decision_id))

        return await self._run(operation)

    async def get_execution(self, workspace_id: str, decision_id: str) -> Execution | None:
        def operation(conn) -> Execution | None:
            row = conn.execute(
                "SELECT * FROM executions WHERE workspace_id=? AND execution_key=?",
                (workspace_id, execution_key_for(decision_id)),
            ).fetchone()
            return self._execution(row) if row else None

        return await self._run(operation)

    async def list_attempts(self, workspace_id: str, decision_id: str) -> list[ExecutionAttempt]:
        def operation(conn) -> list[ExecutionAttempt]:
            rows = conn.execute(
                "SELECT * FROM execution_attempts WHERE workspace_id=? AND execution_key=? ORDER BY attempt",
                (workspace_id, execution_key_for(decision_id)),
            ).fetchall()
            return [
                ExecutionAttempt(r["attempt"], r["actor_id"], ExecutionStatus(r["status"]), r["error"],
                                 parse(r["started_at"]), parse(r["finished_at"]))
                for r in rows
            ]

        return await self._run(operation)

    async def close(self) -> None:
        def operation() -> None:
            with self._lock:
                self._connection.close()

        await asyncio.to_thread(operation)

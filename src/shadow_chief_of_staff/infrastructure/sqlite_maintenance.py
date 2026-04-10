from __future__ import annotations

import os
import sqlite3
import time
from typing import Any

from shadow_chief_of_staff.core.errors import ConfigurationError

SCHEMA_VERSION = 4
REQUIRED_TABLES = frozenset({
    "events", "replay_runs", "conversations", "conversation_events", "pipeline_results", "coordination_candidates",
    "decisions", "decision_transitions", "executions", "audit_log", "role_assignments",
})


def ensure_schema_version(path: str) -> int:
    connection = sqlite3.connect(path, timeout=30)
    try:
        version = connection.execute("PRAGMA user_version").fetchone()[0]
        if version > SCHEMA_VERSION:
            raise ConfigurationError(f"database schema version {version} is newer than supported {SCHEMA_VERSION}")
        if version < SCHEMA_VERSION:
            connection.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
            connection.commit()
    finally:
        connection.close()
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass
    return SCHEMA_VERSION


def verify_database(path: str) -> dict[str, Any]:
    if not os.path.exists(path):
        raise ConfigurationError("database file does not exist")
    connection = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=30)
    try:
        integrity = [row[0] for row in connection.execute("PRAGMA integrity_check")]
        foreign = connection.execute("PRAGMA foreign_key_check").fetchall()
        version = connection.execute("PRAGMA user_version").fetchone()[0]
        tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    finally:
        connection.close()
    return {
        "integrity_ok": integrity == ["ok"],
        "integrity": integrity[:5],
        "foreign_key_violations": len(foreign),
        "schema_version": version,
        "missing_tables": sorted(REQUIRED_TABLES - tables),
    }


def _snapshot(source: str, destination: str) -> None:
    reader = sqlite3.connect(f"file:{source}?mode=ro", uri=True, timeout=30)
    writer = sqlite3.connect(destination)
    try:
        reader.backup(writer)
        writer.execute("PRAGMA journal_mode=DELETE")
        writer.commit()
    finally:
        writer.close()
        reader.close()


def backup_database(source: str, destination: str) -> dict[str, Any]:
    if os.path.exists(destination):
        raise ConfigurationError("backup destination already exists")
    partial = f"{destination}.partial"
    if os.path.exists(partial):
        os.remove(partial)
    started = time.perf_counter()
    _snapshot(source, partial)
    report = verify_database(partial)
    if not report["integrity_ok"]:
        os.remove(partial)
        raise ConfigurationError("backup failed its integrity check")
    os.replace(partial, destination)
    try:
        os.chmod(destination, 0o600)
    except OSError:
        pass
    return {**report, "bytes": os.path.getsize(destination), "seconds": round(time.perf_counter() - started, 3)}


def restore_database(backup: str, destination: str, *, force: bool = False) -> dict[str, Any]:
    report = verify_database(backup)
    if not report["integrity_ok"] or report["missing_tables"]:
        raise ConfigurationError("backup is not a valid database for this application")
    if report["schema_version"] > SCHEMA_VERSION:
        raise ConfigurationError("backup was written by a newer version")
    moved_aside = None
    if os.path.exists(destination):
        if not force:
            raise ConfigurationError("destination exists; pass force to move it aside and restore")
        moved_aside = f"{destination}.pre-restore-{int(time.time())}"
        os.replace(destination, moved_aside)
    for suffix in ("-wal", "-shm"):
        leftover = destination + suffix
        if os.path.exists(leftover):
            os.replace(leftover, (moved_aside or destination) + suffix + ".old")
    partial = f"{destination}.restoring"
    if os.path.exists(partial):
        os.remove(partial)
    _snapshot(backup, partial)
    os.replace(partial, destination)
    try:
        os.chmod(destination, 0o600)
    except OSError:
        pass
    return {**verify_database(destination), "previous_database": moved_aside}

import json

import pytest
from pydantic import ValidationError

from shadow_chief_of_staff.apps.cli import main
from shadow_chief_of_staff.config import Settings

from conftest import raw_payload


def test_settings_read_environment():
    settings = Settings.from_env({"SCOS_WORKER_COUNT": "4", "SCOS_DATABASE_PATH": "x.db"})
    assert settings.worker_count == 4 and settings.database_path == "x.db"


def test_settings_reject_invalid_values():
    with pytest.raises(ValidationError):
        Settings.from_env({"SCOS_MAX_ATTEMPTS": "0"})


def test_cli_ingest_then_list(tmp_path, monkeypatch, capsys):
    import io

    monkeypatch.setenv("SCOS_DATABASE_PATH", str(tmp_path / "cli.db"))
    line = json.dumps(raw_payload())
    monkeypatch.setattr("sys.stdin", io.StringIO(line + "\n" + line + "\n"))
    assert main(["ingest"]) == 0
    results = [json.loads(row) for row in capsys.readouterr().out.splitlines()]
    assert [r["created"] for r in results] == [True, False]
    assert main(["list", "--workspace", "ws-a", "--status", "processed"]) == 0
    listed = [json.loads(row) for row in capsys.readouterr().out.splitlines()]
    assert len(listed) == 1 and listed[0]["status"] == "processed"


def test_cli_context_commands(tmp_path, monkeypatch, capsys):
    import io

    monkeypatch.setenv("SCOS_DATABASE_PATH", str(tmp_path / "ctx.db"))
    lines = [json.dumps(raw_payload(source_event_id=f"e{i}", thread_id="t")) for i in range(3)]
    monkeypatch.setattr("sys.stdin", io.StringIO("\n".join(lines) + "\n"))
    assert main(["ingest"]) == 0
    ingested = [json.loads(row) for row in capsys.readouterr().out.splitlines()]
    assert main(["context", "sync", "--workspace", "ws-a"]) == 0
    assert json.loads(capsys.readouterr().out)["indexed"] == 0
    assert main(["context", "conversations", "--workspace", "ws-a"]) == 0
    [conversation] = [json.loads(row) for row in capsys.readouterr().out.splitlines()]
    assert conversation["event_count"] == 3 and conversation["kind"] == "thread"
    assert main(["context", "show", "--workspace", "ws-a", "--conversation-id", conversation["conversation_id"]]) == 0
    assert len(capsys.readouterr().out.splitlines()) == 3
    assert main(["context", "around", "--workspace", "ws-a", "--event-id", ingested[1]["event_id"], "--before", "1", "--after", "0"]) == 0
    around = [json.loads(row) for row in capsys.readouterr().out.splitlines()]
    assert [row["anchor"] for row in around] == [False, True]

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

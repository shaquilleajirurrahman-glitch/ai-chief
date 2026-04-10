from __future__ import annotations

import os
from typing import Mapping

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class Settings(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    database_path: str = "scos.db"
    worker_count: int = Field(default=2, ge=1, le=64)
    max_attempts: int = Field(default=3, ge=1, le=20)
    retry_base_delay_seconds: float = Field(default=0.5, ge=0)
    retry_max_delay_seconds: float = Field(default=30.0, ge=0)
    queue_maxsize: int = Field(default=1000, ge=1)
    shutdown_timeout_seconds: float = Field(default=10.0, gt=0)
    log_level: str = "INFO"
    routing_require_deterministic: bool = False
    routing_allowed_providers: str = ""
    policy_auto_action_types: str = ""
    policy_calibrated_providers: str = ""
    policy_min_auto_score: float = Field(default=0.9, ge=0, le=1)
    decision_ttl_hours: float = Field(default=168.0, gt=0)
    execution_timeout_seconds: float = Field(default=30.0, gt=0)
    execution_lease_seconds: float = Field(default=60.0, gt=0)
    followup_after_hours: float = Field(default=24.0, ge=0)
    followup_deadline_window_hours: float = Field(default=24.0, ge=0)
    webhook_secret: str | None = Field(default=None, repr=False)
    webhook_require_timestamp: bool = False
    webhook_tolerance_seconds: int = Field(default=300, ge=1, le=3600)
    auth_secret: str | None = Field(default=None, repr=False)
    auth_max_token_ttl_seconds: int = Field(default=3600, ge=1, le=86400)

    @field_validator("database_path")
    @classmethod
    def _database_path(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("database_path must not be empty")
        return value

    @field_validator("log_level")
    @classmethod
    def _log_level(cls, value: str) -> str:
        if value.upper() not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
            raise ValueError("log_level must be a standard logging level")
        return value.upper()

    @model_validator(mode="after")
    def _lease_covers_timeout(self) -> "Settings":
        if self.execution_lease_seconds <= self.execution_timeout_seconds:
            raise ValueError("execution_lease_seconds must exceed execution_timeout_seconds")
        return self

    @model_validator(mode="after")
    def _secrets(self) -> "Settings":
        if self.webhook_secret is not None and len(self.webhook_secret) < 16:
            raise ValueError("webhook_secret must be at least 16 characters")
        if self.auth_secret is not None and len(self.auth_secret) < 32:
            raise ValueError("auth_secret must be at least 32 characters")
        return self

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> "Settings":
        env = os.environ if environ is None else environ
        values = {
            name: env[f"SCOS_{name.upper()}"]
            for name in cls.model_fields
            if f"SCOS_{name.upper()}" in env
        }
        return cls.model_validate(values)


def assess(settings: Settings) -> list[dict[str, str]]:
    issues: list[dict[str, str]] = []

    def warn(setting: str, message: str) -> None:
        issues.append({"level": "warning", "setting": setting, "message": message})

    if settings.auth_secret is None:
        warn("auth_secret", "no authentication secret: authenticated operations are unavailable")
    if settings.webhook_secret is None:
        warn("webhook_secret", "signed webhook ingestion is disabled")
    elif not settings.webhook_require_timestamp:
        warn("webhook_require_timestamp", "delivery freshness is not enforced; duplicates are still deduplicated")
    if not os.path.isabs(settings.database_path):
        warn("database_path", "relative database path depends on the working directory")
    if settings.log_level == "DEBUG":
        warn("log_level", "debug logging increases log volume")
    providers = [name.strip() for name in settings.policy_calibrated_providers.split(",") if name.strip()]
    if "rule_based" in providers:
        warn("policy_calibrated_providers", "rule_based scores are fixed heuristics, not calibrated probabilities")
    if settings.policy_auto_action_types.strip() and not providers:
        warn("policy_auto_action_types", "auto actions can never trigger without a calibrated provider")
    return issues

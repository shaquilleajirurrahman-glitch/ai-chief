from __future__ import annotations

import os
from typing import Mapping

from pydantic import BaseModel, ConfigDict, Field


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

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> "Settings":
        env = os.environ if environ is None else environ
        values = {
            name: env[f"SCOS_{name.upper()}"]
            for name in cls.model_fields
            if f"SCOS_{name.upper()}" in env
        }
        return cls.model_validate(values)

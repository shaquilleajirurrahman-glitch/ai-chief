from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import json
import logging
import time
from typing import Callable, Protocol
from uuid import uuid4

from shadow_chief_of_staff.core.decisions import ACTOR_ID, Actor
from shadow_chief_of_staff.core.errors import AuthenticationError, ConfigurationError

logger = logging.getLogger(__name__)

MIN_SECRET_LENGTH = 32
CLOCK_SKEW_SECONDS = 60
MAX_TOKEN_LENGTH = 2048


class Authenticator(Protocol):
    def authenticate(self, credential: str | None) -> Actor: ...


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def _unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


class HmacTokenAuthenticator:
    def __init__(
        self, secret: str, *, max_ttl_seconds: int = 3600, clock: Callable[[], float] = time.time
    ) -> None:
        if len(secret) < MIN_SECRET_LENGTH:
            raise ConfigurationError(f"auth secret must be at least {MIN_SECRET_LENGTH} characters")
        self._secret = secret.encode()
        self._max_ttl = max_ttl_seconds
        self._clock = clock

    def _sign(self, payload: str) -> str:
        return _b64(hmac.new(self._secret, payload.encode(), hashlib.sha256).digest())

    def issue(self, actor_id: str, workspace_id: str, ttl_seconds: int | None = None) -> str:
        if not ACTOR_ID.match(actor_id) or actor_id.startswith("system:") or not workspace_id.strip():
            raise AuthenticationError("invalid identity")
        ttl = min(ttl_seconds or self._max_ttl, self._max_ttl)
        now = int(self._clock())
        claims = {"sub": actor_id, "ws": workspace_id, "iat": now, "exp": now + ttl, "jti": uuid4().hex}
        payload = _b64(json.dumps(claims, separators=(",", ":"), sort_keys=True).encode())
        return f"{payload}.{self._sign(payload)}"

    def authenticate(self, credential: str | None) -> Actor:
        reason = "malformed"
        try:
            if not credential or len(credential) > MAX_TOKEN_LENGTH or credential.count(".") != 1:
                raise ValueError
            payload, signature = credential.split(".")
            if not hmac.compare_digest(self._sign(payload), signature):
                reason = "bad signature"
                raise ValueError
            claims = json.loads(_unb64(payload))
            now = self._clock()
            subject, workspace = claims["sub"], claims["ws"]
            issued, expires = int(claims["iat"]), int(claims["exp"])
            if not isinstance(subject, str) or not isinstance(workspace, str):
                raise ValueError
            if expires <= now:
                reason = "expired"
                raise ValueError
            if issued > now + CLOCK_SKEW_SECONDS or expires - issued > self._max_ttl:
                reason = "invalid lifetime"
                raise ValueError
            if not ACTOR_ID.match(subject) or subject.startswith("system:") or not workspace.strip():
                reason = "invalid subject"
                raise ValueError
        except (ValueError, KeyError, TypeError, binascii.Error, json.JSONDecodeError, UnicodeDecodeError):
            logger.warning("authentication failed", extra={"reason": reason})
            raise AuthenticationError("invalid credential") from None
        return Actor.verified(subject, workspace)

from __future__ import annotations

from datetime import datetime
from typing import Callable

from shadow_chief_of_staff.core.decisions import Actor, Permission, Role
from shadow_chief_of_staff.core.errors import AuthorizationDenied
from shadow_chief_of_staff.infrastructure.sqlite_decision_store import SqliteDecisionStore


class AccessService:
    def __init__(self, store: SqliteDecisionStore, clock: Callable[[], datetime]) -> None:
        self._store = store
        self._clock = clock

    def _valid(self, actor: Actor) -> None:
        if not actor.is_valid:
            raise AuthorizationDenied("missing identity or workspace")

    async def bootstrap(self, workspace_id: str, target_id: str) -> bool:
        return await self._store.bootstrap_admin(workspace_id, target_id, self._clock())

    async def grant(self, actor: Actor, target_id: str, role: Role) -> bool:
        self._valid(actor)
        return await self._store.grant_role(actor.workspace_id, actor, target_id, role, self._clock())

    async def revoke(self, actor: Actor, target_id: str, role: Role) -> bool:
        self._valid(actor)
        return await self._store.revoke_role(actor.workspace_id, actor, target_id, role, self._clock())

    async def roles(self, actor: Actor, target_id: str | None = None) -> frozenset[Role]:
        self._valid(actor)
        await self._store.authorize(actor.workspace_id, actor, Permission.VIEW, "role", target_id or actor.actor_id, "role.view", self._clock())
        return await self._store.roles_of(actor.workspace_id, target_id or actor.actor_id)

    async def can(self, actor: Actor, permission: Permission) -> bool:
        if not actor.is_valid:
            return False
        return await self._store.has_permission(actor.workspace_id, actor.actor_id, permission)

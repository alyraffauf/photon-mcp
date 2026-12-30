"""Spectrum line selection and single-flight token renewal."""

import asyncio
import base64
import math
import re
from dataclasses import dataclass, field

from photon_mcp.cloud import Cloud, items
from photon_mcp.config import E164, Project
from photon_mcp.errors import AccessDeniedError, PhotonError
from photon_mcp.protocol import Object


def _number(raw: object) -> str | None:
    if isinstance(raw, str):
        value = re.sub(r"[\s.()-]", "", raw)
        if re.fullmatch(E164, value):
            return value
    return None


@dataclass(frozen=True, slots=True)
class Assignment:
    number: str | None
    opted_in: bool


def _assignment(value: object, recipient: str) -> Assignment | None:
    if not isinstance(value, dict):
        return None
    if _number(value.get("phoneNumber")) != recipient:
        return None
    meta = value.get("meta")
    opted_in = isinstance(meta, dict) and bool(meta.get("opt_in"))
    return Assignment(_number(value.get("assignedPhoneNumber")), opted_in)


@dataclass(frozen=True, slots=True)
class Lease:
    instance: str | None
    token: str = field(repr=False)
    lifetime: float


def _dedicated(
    numbers: object, auth: object, assigned: str | None
) -> tuple[str, object]:
    if assigned and isinstance(numbers, dict) and isinstance(auth, dict):
        for instance, value in numbers.items():
            if (
                _number(value) == assigned
                and isinstance(instance, str)
                and re.fullmatch(r"[a-zA-Z0-9-]{1,63}", instance)
            ):
                return instance, auth.get(instance)
    raise AccessDeniedError("No dedicated instance for the assigned number")


def _lease(data: object, assigned: str | None) -> Lease:
    match data:
        case {"type": "shared", "token": token, "expiresIn": expiry}:
            instance = None
        case {
            "type": "dedicated",
            "expiresIn": expiry,
            "numbers": numbers,
            "auth": auth,
        }:
            instance, token = _dedicated(numbers, auth, assigned)
        case _:
            raise PhotonError("Invalid Spectrum plan")
    if not isinstance(token, str) or not token.strip():
        raise PhotonError("Missing Spectrum token")
    if not token.isascii() or not token.isprintable():
        raise AccessDeniedError("Invalid Photon token")
    if not isinstance(expiry, (int, float, str)):
        raise PhotonError("Invalid Spectrum token lifetime")
    try:
        lifetime = float(expiry)
    except TypeError, ValueError, OverflowError:
        raise PhotonError("Invalid Spectrum token lifetime") from None
    if (
        not math.isfinite(lifetime)
        or lifetime <= 0
        or isinstance(expiry, bool)
    ):
        raise PhotonError("Invalid Spectrum token lifetime")
    return Lease(instance, token, lifetime)


class Spectrum:
    def __init__(self, project: Project, cloud: Cloud) -> None:
        self.cloud = cloud
        self.project = project
        self.assigned = project.assigned_number
        self.lease: Lease | None = None
        self._renew_at = 0.0
        self._lock = asyncio.Lock()

    async def _request(self, route: str, body: Object | None = None) -> object:
        identity = self.project.project_id
        secret = self.project.project_secret.get_secret_value()
        auth = base64.b64encode(f"{identity}:{secret}".encode()).decode()
        reply = await self.cloud.request(
            f"/projects/{identity}/{route}", f"Basic {auth}", body
        )
        return reply.payload()

    async def user(self, *, register: bool = False) -> Assignment | None:
        recipient = self.project.recipient
        if recipient is None:
            return None
        users = items(await self._request("users/"), "users")
        match = None
        for value in users:
            if entry := _assignment(value, recipient):
                if entry.opted_in:
                    return entry
                match = match or entry
        if match or not register:
            return match
        created = await self._request(
            "users/", {"phoneNumber": recipient, "type": "shared"}
        )
        if isinstance(created, dict) and "user" in created:
            created = created["user"]
        registered = _assignment(created, recipient)
        if registered is None:
            raise PhotonError("Invalid Spectrum registration for this phone")
        return registered

    async def resolve(self) -> str | None:
        return (await self._credentials()).instance

    async def _credentials(self) -> Lease:
        async with self._lock:
            now = asyncio.get_running_loop().time()
            if self.lease and now < self._renew_at:
                return self.lease
            # Shared lines can change numbers without changing endpoints.
            user = await self.user()
            assigned = (
                user.number
                if user and user.number
                else self.project.assigned_number
            )
            if (self.lease or self.assigned) and assigned != self.assigned:
                raise AccessDeniedError(
                    "Spectrum line changed. Check the pairing and run setup."
                )
            data = await self._request("imessage/tokens", {})
            lease = _lease(data, assigned)
            if self.lease and lease.instance != self.lease.instance:
                raise AccessDeniedError("Spectrum routing changed. Reconnect.")
            self.assigned = assigned
            self.lease = lease
            self._renew_at = (
                now + lease.lifetime - min(30, lease.lifetime / 10)
            )
            return lease

    async def token(self) -> str:
        return (await self._credentials()).token

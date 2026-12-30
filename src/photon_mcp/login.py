"""Photon dashboard device authorization for first-time setup only."""

import asyncio
import re
from collections.abc import Callable, Iterator
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, SecretStr, ValidationError

from photon_mcp.cloud import Cloud, Response, items
from photon_mcp.config import PROJECT_ID, Project
from photon_mcp.errors import PhotonError
from photon_mcp.protocol import Object

DASHBOARD = "https://app.photon.codes"
_NAME = "photon-mcp"
_CLIENT_ID = "photon-cli"


class DeviceCode(BaseModel):
    model_config = ConfigDict(allow_inf_nan=False, hide_input_in_errors=True)
    device_code: SecretStr = Field(min_length=1)
    user_code: str = Field(pattern=r"^[a-zA-Z0-9 -]{1,64}$")
    verification_uri_complete: str | None = None
    verification_uri: str | None = None
    interval: float | None = None
    expires_in: float | None = None

    def link(self, origin: str) -> str:
        link = self.verification_uri_complete or self.verification_uri or ""
        expected = urlsplit(origin)
        try:
            url = urlsplit(link)
        except ValueError:
            raise PhotonError("Invalid device login URL") from None
        if (
            url.scheme != expected.scheme
            or url.netloc.lower() != expected.netloc.lower()
            or not link.isprintable()
            or "\\" in link
        ):
            raise PhotonError("Invalid device login URL")
        return link


def _backoff(response: Response) -> int | None:
    if response.status == 429:
        return 10
    if response.status // 100 == 2:
        return None
    match response.body:
        case {"error": "authorization_pending"} | {
            "message": "authorization_pending"
        }:
            return 0
        case {"error": "slow_down"} | {"message": "slow_down"}:
            return 5
        case _:
            raise PhotonError("Photon device approval failed")


async def _poll(cloud: Cloud, code: DeviceCode) -> Response:
    body: Object = {
        "client_id": _CLIENT_ID,
        "device_code": code.device_code.get_secret_value(),
        "grant_type": "urn:ietf:params:oauth:grant-type:device_code",
    }
    interval = (
        max(1, code.interval) if code.interval and code.interval > 0 else 5
    )
    lifetime = (
        code.expires_in if code.expires_in and code.expires_in > 0 else 300
    )
    loop = asyncio.get_running_loop()
    deadline = loop.time() + min(lifetime, 30 * 60)
    while loop.time() + interval < deadline:
        await asyncio.sleep(interval)
        response = await cloud.request("/api/auth/device/token", body=body)
        delay = _backoff(response)
        if delay is None:
            return response
        interval += delay
    raise PhotonError("Photon device login timed out")


def _tokens(response: Response) -> Iterator[str]:
    body = response.body
    if isinstance(body, dict):
        for entry in (body, body.get("session"), body.get("data")):
            if isinstance(entry, dict):
                for key in ("access_token", "accessToken"):
                    if isinstance(value := entry.get(key), str):
                        yield value
    if response.auth_token:
        yield response.auth_token


async def _authorize(cloud: Cloud, response: Response) -> str:
    for raw in _tokens(response):
        token = re.sub(r"(?i)^bearer\s+", "", raw.strip())
        if not token or not token.isascii() or not token.isprintable():
            continue
        auth = f"Bearer {token}"
        try:
            session = (
                await cloud.request("/api/auth/get-session", auth)
            ).payload()
            if not isinstance(session, dict) or not session.get("user"):
                continue
            reply = await cloud.request("/api/projects/", auth)
            projects = items(reply.payload(), "projects")
        except PhotonError:
            continue
        for project in projects:
            if (
                isinstance(project, dict)
                and str(project.get("name")).casefold() == _NAME
            ):
                raise PhotonError(
                    "A photon-mcp project already exists. Supply its "
                    "PHOTON_PROJECT_ID and PHOTON_PROJECT_SECRET."
                )
        return auth
    raise PhotonError("Device login did not authorize project management")


async def create_project(
    origin: str, recipient: str, notify: Callable[[str], object]
) -> Project:
    cloud = Cloud(origin)
    reply = await cloud.request(
        "/api/auth/device/code",
        body={"client_id": _CLIENT_ID, "scope": "openid profile email"},
    )
    try:
        code = DeviceCode.model_validate(reply.payload())
    except ValidationError:
        raise PhotonError("Invalid Photon device code") from None
    notify(f"Open {code.link(origin)} and approve code {code.user_code}.\n")
    auth = await _authorize(cloud, await _poll(cloud, code))
    created = await cloud.request(
        "/api/projects",
        auth,
        {
            "name": _NAME,
            "location": "United States",
            "template": False,
            "observability": False,
        },
    )
    match created.payload():
        case {"id": str(key)} if re.fullmatch(PROJECT_ID, key):
            pass
        case _:
            raise PhotonError("Missing new Photon project ID")
    # Only the project just created gets a fresh secret.
    reply = await cloud.request(
        f"/api/projects/{key}/regenerate-secret", auth, {}
    )
    match reply.payload():
        case {"projectSecret": str(secret)} if secret:
            return Project(
                project_id=key,
                project_secret=SecretStr(secret),
                recipient=recipient,
            )
        case _:
            raise PhotonError("Missing new Photon project secret")

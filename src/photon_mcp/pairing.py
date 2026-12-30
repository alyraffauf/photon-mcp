"""Set up a Spectrum pairing or inspect it without sending anything."""

import asyncio
import io
import re
from collections.abc import Callable
from contextlib import aclosing
from pathlib import Path

from dotenv import dotenv_values

from photon_mcp.cloud import Cloud
from photon_mcp.config import (
    E164,
    SPECTRUM,
    Environment,
    Project,
    Settings,
    default_project,
    private_file,
)
from photon_mcp.connection import Connection
from photon_mcp.errors import PhotonError
from photon_mcp.login import DASHBOARD, create_project
from photon_mcp.protocol import Object
from photon_mcp.spectrum import Assignment, Spectrum


def _credentials(
    path: Path, env: Environment, phone: str, env_file: Path | None
) -> Project | None:
    if env_file is not None:
        try:
            text = private_file(env_file).decode()
        except UnicodeError:
            raise PhotonError("Expected a UTF-8 credentials file") from None
        values = dotenv_values(stream=io.StringIO(text), interpolate=False)
        credentials = {k: v for k, v in values.items() if v is not None}
        return Project.from_env(credentials, phone)
    saved = Project.if_present(path)
    if env.get("PHOTON_PROJECT_ID") or env.get("PHOTON_PROJECT_SECRET"):
        project = Project.from_env(env, phone)
        if saved is None or saved.project_id != project.project_id:
            return project
        saved = saved.model_copy(
            update={"project_secret": project.project_secret}
        )
    if saved is None or phone == saved.recipient:
        return saved
    return saved.model_copy(
        update={"recipient": phone, "assigned_number": None}
    )


def _info(project: Project, user: Assignment | None) -> Object:
    assigned = (user and user.number) or project.assigned_number
    return {
        "recipient": project.recipient,
        "assigned_number": assigned,
        "opted_in": user is not None and user.opted_in,
    }


async def setup(
    env: Environment,
    phone: str,
    env_file: Path | None,
    notify: Callable[[str], object],
) -> Object:
    phone = re.sub(r"[\s.()-]", "", phone)
    if not re.fullmatch(E164, phone):
        raise PhotonError("Specify a phone number in E.164 format")
    path = default_project(env)
    cloud = Cloud(env.get("PHOTON_SPECTRUM_HOST") or SPECTRUM)
    project = await asyncio.to_thread(_credentials, path, env, phone, env_file)
    if project is None:
        host = env.get("PHOTON_DASHBOARD_HOST") or DASHBOARD
        project = await create_project(host, phone, notify)
        # Keep the newly issued credentials even if registration fails.
        await asyncio.to_thread(project.save, path)

    user = await Spectrum(project, cloud).user(register=env_file is None)
    if env_file is not None and not (user and user.number):
        raise PhotonError("This phone has no assigned number in the project")
    if user and user.number:
        project = project.model_copy(update={"assigned_number": user.number})
    await asyncio.to_thread(project.save, path)
    return _info(project, user)


async def status(settings: Settings) -> Object:
    if isinstance(settings.pair, Project) and settings.pair.recipient:
        service = Spectrum(settings.pair, Cloud(settings.spectrum))
        return _info(settings.pair, await service.user())
    async with aclosing(Connection(settings)) as connection:
        if settings.pair.recipient is None:
            api = await connection.api()
            result = await api.unary("GetChatCount", {})
            return {"chat_count": result["count"]}
        line = await connection.line()
        return {"recipient": line.recipient, "chat_guid": line.chat}

"""End-to-end setup and status with a local dashboard and Spectrum."""

import asyncio
import json
import sys
from pathlib import Path

import pytest
from spectrum_service import Request, service

from photon_mcp.__main__ import main
from photon_mcp.cloud import Response
from photon_mcp.config import Project, Settings, default_project
from photon_mcp.errors import PhotonError
from photon_mcp.pairing import setup, status

PHONE = "+15550101111"
LINE = "+15550102222"
USER = {"phoneNumber": PHONE, "assignedPhoneNumber": LINE}
INFO = {"recipient": PHONE, "assigned_number": LINE, "opted_in": False}
CREDENTIALS = {
    "PHOTON_PROJECT_ID": "one",
    "PHOTON_PROJECT_SECRET": "two",
}


def saved_project(path: Path) -> None:
    project = Project.from_env(
        {**CREDENTIALS, "PHOTON_ASSIGNED_NUMBER": LINE}, PHONE
    )
    project.model_copy(update={"session": "albedo"}).save(path)


async def test_unrelated_registration_preserves_original_pairing(
    tmp_path: Path,
) -> None:
    path = tmp_path / "photon.json"
    saved_project(path)
    previous = path.read_bytes()
    with service(Response(200, []), Response(200, USER)) as api:
        env = {
            "PHOTON_PROJECT_FILE": str(path),
            "PHOTON_SPECTRUM_HOST": api.origin,
            "PHOTON_DASHBOARD_HOST": api.origin,
        }
        with pytest.raises(PhotonError):
            await setup(env, "+15550103333", None, pytest.fail)
        assert path.read_bytes() == previous


async def test_repair_clears_old_assignment_and_rotates_secret(
    tmp_path: Path,
) -> None:
    path = tmp_path / "photon.json"
    saved_project(path)
    new_phone = "+15550103333"
    with service(
        Response(200, [USER]),
        Response(200, {"user": {"phoneNumber": new_phone}}),
    ) as api:
        env = {
            **CREDENTIALS,
            "PHOTON_PROJECT_FILE": str(path),
            "PHOTON_SPECTRUM_HOST": api.origin,
            "PHOTON_DASHBOARD_HOST": api.origin,
            "PHOTON_PROJECT_SECRET": "new",
        }
        assert await setup(env, new_phone, None, pytest.fail) == {
            "recipient": new_phone,
            "assigned_number": None,
            "opted_in": False,
        }
        assert Project.load(path) == Project.from_env(
            env, new_phone
        ).model_copy(update={"session": "albedo"})
        assert api.requests == [
            Request("GET", "/projects/one/users/", "Basic b25lOm5ldw=="),
            Request(
                "POST",
                "/projects/one/users/",
                "Basic b25lOm5ldw==",
                {"phoneNumber": new_phone, "type": "shared"},
            ),
        ]


async def test_dotenv_is_lookup_only_even_with_exported_credentials(
    tmp_path: Path,
) -> None:
    path = tmp_path / "photon.json"
    saved_project(path)
    previous = path.read_bytes()
    dotenv = tmp_path / "project.env"
    dotenv.touch(mode=0o600)
    dotenv.write_text(
        "PHOTON_PROJECT_ID=imported\nPHOTON_PROJECT_SECRET=two\n"
    )
    with service(Response(200, []), Response(200, [USER])) as api:
        env = {
            **CREDENTIALS,
            "PHOTON_PROJECT_FILE": str(path),
            "PHOTON_SPECTRUM_HOST": api.origin,
            "PHOTON_DASHBOARD_HOST": api.origin,
        }
        with pytest.raises(PhotonError):
            await setup(env, PHONE, dotenv, pytest.fail)
        assert path.read_bytes() == previous
        path.write_text("{")
        assert await setup(env, PHONE, dotenv, pytest.fail) == INFO
        imported = Project.load(path)
        assert imported.project_id == "imported"
        assert imported.assigned_number == LINE
        assert [(req.method, req.path) for req in api.requests] == [
            ("GET", "/projects/imported/users/"),
        ] * 2


async def test_dotenv_must_be_a_private_regular_file(tmp_path: Path) -> None:
    dotenv = tmp_path / "project.env"
    dotenv.write_text("PHOTON_PROJECT_ID=one\nPHOTON_PROJECT_SECRET=two")
    dotenv.chmod(0o644)
    link = tmp_path / "link"
    link.symlink_to(dotenv)
    with service(Response(200, [USER])) as api:
        env = {"HOME": str(tmp_path), "PHOTON_SPECTRUM_HOST": api.origin}
        for source in [dotenv, link, tmp_path, tmp_path / "missing"]:
            with pytest.raises(PhotonError):
                await setup(env, PHONE, source, pytest.fail)
            dotenv.chmod(0o600)
        assert not api.requests
        assert not default_project(env).exists()


@pytest.fixture
async def delays(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    seconds: list[float] = []

    async def wait(delay: float) -> None:
        seconds.append(delay)

    monkeypatch.setattr(asyncio, "sleep", wait)
    monkeypatch.setattr(
        asyncio.get_running_loop(), "time", lambda: sum(seconds)
    )
    return seconds


SESSION = Response(200, {"user": {"id": "member"}})
APPROVAL = Response(200, {"access_token": "login"})
PROJECTS = Response(200, {"projects": [{"name": "another"}]})
CREATED = Response(201, {"id": "one"})
CODE = {"device_code": "private", "user_code": "AB-12", "interval": 2}


async def test_device_login_keeps_issued_project_for_registration_retry(
    tmp_path: Path, delays: list[float]
) -> None:
    code = dict(CODE)
    with service(
        Response(200, code),
        Response(400, {"error": "authorization_pending"}),
        Response(400, {"message": "slow_down"}),
        Response(429, b"Too many requests"),
        Response(
            200,
            {
                "access_token": "bad\nvalue",
                "accessToken": "expired",
                "session": {"access_token": "guest"},
            },
            "Bearer login",
        ),
        Response(401, None),
        Response(200, {}),
        SESSION,
        PROJECTS,
        CREATED,
        Response(200, {"projectSecret": "two"}),
        Response(200, []),
        Response(503, None),
        Response(200, []),
        Response(200, USER),
        Response(200, []),
    ) as api:
        code["verification_uri_complete"] = api.origin + "/login"
        env = {
            "HOME": str(tmp_path),
            "PHOTON_SPECTRUM_HOST": api.origin,
            "PHOTON_DASHBOARD_HOST": api.origin,
        }
        notices: list[str] = []
        with pytest.raises(PhotonError):
            await setup(env, "+1 (555) 010-1111", None, notices.append)
        assert Settings.load(env).pair == Project.from_env(CREDENTIALS, PHONE)
        assert delays == [2, 2, 7, 17]
        assert len(notices) == 1
        assert api.origin + "/login" in notices[0] and "AB-12" in notices[0]
        assert "private" not in notices[0]
        assert await setup(env, PHONE, None, pytest.fail) == INFO
        assert await status(Settings.load(env)) == INFO
        poll = Request(
            "POST",
            "/api/auth/device/token",
            body={
                "client_id": "photon-cli",
                "device_code": "private",
                "grant_type": "urn:ietf:params:oauth:grant-type:device_code",
            },
        )
        dashboard = [
            req for req in api.requests if req.path.startswith("/api/")
        ]
        assert dashboard == [
            Request(
                "POST",
                "/api/auth/device/code",
                body={
                    "client_id": "photon-cli",
                    "scope": "openid profile email",
                },
            ),
            poll,
            poll,
            poll,
            poll,
            Request("GET", "/api/auth/get-session", "Bearer expired"),
            Request("GET", "/api/auth/get-session", "Bearer guest"),
            Request("GET", "/api/auth/get-session", "Bearer login"),
            Request("GET", "/api/projects/", "Bearer login"),
            Request(
                "POST",
                "/api/projects",
                "Bearer login",
                {
                    "name": "photon-mcp",
                    "location": "United States",
                    "template": False,
                    "observability": False,
                },
            ),
            Request(
                "POST",
                "/api/projects/one/regenerate-secret",
                "Bearer login",
                {},
            ),
        ]


@pytest.mark.parametrize(
    "data",
    [
        {},
        {**CODE, "verification_uri": "https://elsewhere.invalid"},
        {**CODE, "verification_uri": "https://["},
    ],
)
async def test_invalid_device_code_never_prompts(
    tmp_path: Path, data: dict[str, object]
) -> None:
    with service(Response(200, data)) as api:
        env = {
            "HOME": str(tmp_path),
            "PHOTON_DASHBOARD_HOST": api.origin,
            "PHOTON_SPECTRUM_HOST": api.origin,
        }
        with pytest.raises(PhotonError):
            await setup(env, PHONE, None, pytest.fail)
        assert len(api.requests) == 1
        assert Project.if_present(default_project(env)) is None


@pytest.mark.parametrize(
    "steps",
    [
        (),
        (Response(400, {"error": "authorization_pending"}),),
        (Response(400, {"error": "denied"}),),
        (Response(200, {}),),
        (Response(200, {"access_token": "ñ"}),),
        (Response(200, None, "login"), SESSION, Response(200, {})),
        (
            Response(200, {"data": {"access_token": "login"}}),
            SESSION,
            Response(200, {}),
        ),
        (APPROVAL, SESSION, Response(200, [{"name": "Photon-MCP"}])),
        (APPROVAL, SESSION, PROJECTS, Response(200, {"id": "../invalid"})),
        (APPROVAL, SESSION, PROJECTS, CREATED, Response(200, {})),
        (
            APPROVAL,
            SESSION,
            PROJECTS,
            CREATED,
            Response(200, {"projectSecret": "\ud800"}),
        ),
    ],
)
async def test_device_failure_stops_without_publishing_a_pairing(
    tmp_path: Path, delays: list[float], steps: tuple[Response, ...]
) -> None:
    code = {**CODE, "expires_in": 4 if steps else 2}
    with service(Response(200, code), *steps) as api:
        code["verification_uri"] = api.origin + "/login"
        env = {
            "HOME": str(tmp_path),
            "PHOTON_DASHBOARD_HOST": api.origin,
            "PHOTON_SPECTRUM_HOST": api.origin,
        }
        with pytest.raises(PhotonError) as error:
            await setup(env, PHONE, None, lambda _: None)
        assert "private" not in str(error.value)
        assert len(api.requests) == len(steps) + 1
        assert delays == ([2] if steps else [])
        assert Project.if_present(default_project(env)) is None


@pytest.mark.parametrize("interval", [None, -1])
async def test_login_defaults_for_null_or_invalid_fields(
    tmp_path: Path, delays: list[float], interval: int | None
) -> None:
    code = {
        **CODE,
        "verification_uri_complete": None,
        "interval": interval,
        "expires_in": None,
    }
    with service(Response(200, code), Response(403, b"Denied")) as api:
        code["verification_uri"] = api.origin + "/login"
        env = {"HOME": str(tmp_path), "PHOTON_DASHBOARD_HOST": api.origin}
        with pytest.raises(PhotonError, match="approval failed"):
            await setup(env, PHONE, None, lambda _: None)
        assert delays == [5]


async def test_login_never_waits_hours_for_a_poll(
    tmp_path: Path, delays: list[float]
) -> None:
    code = {**CODE, "interval": 3600, "expires_in": 300_000}
    with service(Response(200, code)) as api:
        code["verification_uri"] = api.origin + "/login"
        env = {"HOME": str(tmp_path), "PHOTON_DASHBOARD_HOST": api.origin}
        with pytest.raises(PhotonError, match="timed out"):
            await setup(env, PHONE, None, lambda _: None)
    assert not delays


def test_cli_setup_and_status_use_saved_project(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    path = tmp_path / "photon.json"
    saved_project(path)
    monkeypatch.delenv("HOME", raising=False)
    monkeypatch.delenv("PHOTON_ASSIGNED_NUMBER", raising=False)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    monkeypatch.setenv("PHOTON_PROJECT_FILE", str(path))
    monkeypatch.setenv("PHOTON_PROJECT_ID", "replacement")
    monkeypatch.setenv("PHOTON_PROJECT_SECRET", "private")
    with service(Response(200, [USER]), Response(200, [USER])) as api:
        monkeypatch.setenv("PHOTON_SPECTRUM_HOST", api.origin)
        monkeypatch.setenv("PHOTON_DASHBOARD_HOST", api.origin)
        monkeypatch.setattr(
            sys, "argv", ["photon-mcp", "setup", "--phone", PHONE]
        )
        main()
        assert json.loads(capsys.readouterr().out) == INFO
        monkeypatch.setenv("PHOTON_PROJECT_ID", "ignored")
        monkeypatch.setattr(sys, "argv", ["photon-mcp", "status"])
        main()
        output = capsys.readouterr()
        assert json.loads(output.out) == INFO
        assert not output.err
        assert [req.path for req in api.requests] == [
            "/projects/replacement/users/"
        ] * 2


@pytest.mark.parametrize("failure", ["phone", "encoding", "save"])
def test_cli_errors_do_not_disclose_credentials(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    failure: str,
) -> None:
    dotenv = tmp_path / "project.env"
    dotenv.touch(mode=0o600)
    dotenv.write_bytes(
        b"\xffprivate"
        if failure == "encoding"
        else b"PHOTON_PROJECT_ID=one\nPHOTON_PROJECT_SECRET=private"
    )
    path = tmp_path / "photon.json"
    saved_project(path)
    previous = path.read_bytes()
    if failure == "save":

        def fail_replace(*_args: object) -> None:
            raise OSError("private")

        monkeypatch.setattr(Path, "replace", fail_replace)
    args = [
        "photon-mcp",
        "setup",
        "--phone",
        "invalid" if failure == "phone" else PHONE,
        "--env-file",
        str(dotenv),
    ]
    monkeypatch.setattr(sys, "argv", args)
    monkeypatch.setenv("PHOTON_PROJECT_FILE", str(path))
    with service(Response(200, [USER])) as api:
        monkeypatch.setenv("PHOTON_SPECTRUM_HOST", api.origin)
        monkeypatch.setenv("PHOTON_DASHBOARD_HOST", api.origin)
        with pytest.raises(SystemExit) as result:
            main()
        assert result.value.code == 2
        output = capsys.readouterr()
        assert not output.out and output.err
        assert "private" not in output.err
        assert path.read_bytes() == previous
        assert set(tmp_path.iterdir()) == {path, dotenv}

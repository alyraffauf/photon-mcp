"""Private files, credential priority, and running pairing identity."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest
from hypothesis import given, strategies as st
from pydantic import SecretStr

from photon_mcp.config import Advanced, Project, Settings, address
from photon_mcp.errors import AccessDeniedError, PhotonError

PHONE = "+15550101111"
LINE = "+15550102222"
CREDENTIALS = {
    "PHOTON_PROJECT_ID": "one",
    "PHOTON_PROJECT_SECRET": "private",
}
DIRECT = {
    "PHOTON_ADDRESS": "Example.Org",
    "PHOTON_TOKEN": "token",
    "PHOTON_RECIPIENT": PHONE,
}
PAIR = {
    "projectId": "saved",
    "projectSecret": "sécret-星",
    "recipient": PHONE,
    "assignedNumber": LINE,
    "session": "albedo",
}


def test_serving_prefers_saved_pair_then_project_then_direct(
    tmp_path: Path,
) -> None:
    env = {"HOME": str(tmp_path), **DIRECT}
    direct = Settings.load(env)
    assert direct.pair == Advanced(
        "example.org:443", PHONE, SecretStr("token")
    )
    assert direct.state == tmp_path / ".local/state/photon-mcp"
    direct.check_pairing()

    env.update(CREDENTIALS)
    project = Settings.load(env)
    assert project.pair == Project.from_env(CREDENTIALS, PHONE)
    project.check_pairing()
    assert project.scope != direct.scope
    canonical = Settings.load(
        {
            **env,
            "PHOTON_SPECTRUM_HOST": "https://Spectrum.Photon.Codes:443/",
            "PHOTON_ASSIGNED_NUMBER": "",
        }
    )
    assert canonical.scope == project.scope
    other = Settings.load(
        {**env, "PHOTON_SPECTRUM_HOST": "https://other.test"}
    )
    assert other.scope != project.scope

    path = tmp_path / ".config/photon-mcp/photon.json"
    path.parent.mkdir(parents=True)
    path.touch(0o600)
    path.write_text(json.dumps(PAIR))
    settings = Settings.load(env)
    assert settings.project_file == path
    assert settings.pair == Project.model_validate(PAIR)
    assert settings.scope != project.scope
    path.write_text("{")
    with pytest.raises(PhotonError):
        Settings.load(env)
    path.unlink()
    with pytest.raises(PhotonError):
        Settings.load({**env, "PHOTON_PROJECT_FILE": str(path)})


def test_scope_separates_projects_lines_recipients_and_sessions(
    tmp_path: Path,
) -> None:
    revisions = [
        PAIR,
        {**PAIR, "projectId": "other"},
        {**PAIR, "assignedNumber": None},
        {**PAIR, "recipient": LINE},
        {**PAIR, "session": "other"},
    ]
    scopes = {
        Settings(Project.model_validate(fields), tmp_path).scope
        for fields in revisions
    }
    assert len(scopes) == len(revisions)


@pytest.mark.parametrize(
    "credentials",
    [
        {"PHOTON_PROJECT_ID": "one"},
        {"PHOTON_PROJECT_SECRET": "private"},
        {**CREDENTIALS, "PHOTON_PROJECT_ID": "not valid"},
        {**CREDENTIALS, "PHOTON_PROJECT_SECRET": "private\udc80"},
        {**CREDENTIALS, "PHOTON_ASSIGNED_NUMBER": "invalid"},
        {"PHOTON_RECIPIENT": "bad;email@example.org"},
        {"PHOTON_TOKEN": "  "},
        {"PHOTON_ADDRESS": ""},
    ],
)
def test_bad_credentials_do_not_fall_back(
    tmp_path: Path, credentials: dict[str, str]
) -> None:
    with pytest.raises(PhotonError) as result:
        Settings.load({"HOME": str(tmp_path), **DIRECT, **credentials})
    assert "private" not in str(result.value)


@pytest.mark.parametrize("credentials", [DIRECT, CREDENTIALS])
def test_only_account_mode_allows_an_unpaired_environment(
    tmp_path: Path, credentials: dict[str, str]
) -> None:
    env = {"HOME": str(tmp_path), **credentials}
    env.pop("PHOTON_RECIPIENT", None)
    with pytest.raises(PhotonError):
        Settings.load(env)
    assert Settings.load(env, account=True).pair.recipient is None


def test_legacy_token_file_takes_priority_and_is_rechecked(
    tmp_path: Path,
) -> None:
    path = tmp_path / "token"
    path.touch(0o600)
    path.write_text("from-file\n")
    env = {
        "HOME": str(tmp_path),
        "ALBEDO_PHOTON_ADDRESS": "[::1]:8443",
        "ALBEDO_PHOTON_TOKEN_FILE": str(path),
        "ALBEDO_PHOTON_RECIPIENT": "User@example.org",
        "ALBEDO_PHOTON_SESSION_ID": "albedo",
        "IMESSAGE_TOKEN": "ignored",
        "XDG_STATE_HOME": str(tmp_path),
        "SSL_CERT_FILE": "system.pem",
        "PHOTON_CA_FILE": "custom.pem",
    }
    settings = Settings.load(env)
    assert settings.state == tmp_path / "photon-mcp"
    assert settings.ca_file == Path("custom.pem")
    assert settings.pair == Advanced(
        "[::1]:8443",
        "User@example.org",
        SecretStr("from-file"),
        "albedo",
        path,
    )
    settings.check_pairing()
    env.pop("ALBEDO_PHOTON_TOKEN_FILE")
    env["PHOTON_STATE_DIR"] = str(tmp_path)
    fallback = Settings.load(env)
    assert fallback.state == tmp_path
    assert isinstance(fallback.pair, Advanced)
    assert fallback.pair.token.get_secret_value() == "ignored"
    assert fallback.scope != settings.scope
    env["IMESSAGE_TOKEN"] = "from-file"
    assert Settings.load(env).scope == settings.scope
    assert (
        Settings.load({**env, "PHOTON_ADDRESS": "other"}).scope
        != settings.scope
    )
    path.write_text("rotated")
    with pytest.raises(AccessDeniedError):
        settings.check_pairing()
    path.write_bytes(b"\xff")
    with pytest.raises(AccessDeniedError):
        settings.check_pairing()
    with pytest.raises(PhotonError):
        Settings.load({**env, "PHOTON_TOKEN_FILE": str(path)})


@given(
    st.lists(
        st.sampled_from(
            [
                {},
                {"projectSecret": "rotated"},
                {"recipient": LINE},
                {"assignedNumber": None},
                {"session": "changed"},
                {"projectId": "other"},
                {"recipient": None},
                {"projectId": "invalid!"},
            ]
        ),
        min_size=3,
        max_size=8,
    )
)
def test_running_pairing_compares_each_revision_to_startup(
    revisions: list[dict[str, str | None]],
) -> None:
    with TemporaryDirectory() as directory:
        path = Path(directory) / "photon.json"
        path.touch(0o600)
        path.write_text(json.dumps(PAIR))
        settings = Settings.load(
            {"HOME": directory, "PHOTON_PROJECT_FILE": str(path)}
        )
        for patch in revisions:
            path.write_text(json.dumps({**PAIR, **patch}, indent=2))
            if patch:
                with pytest.raises(AccessDeniedError):
                    settings.check_pairing()
            else:
                settings.check_pairing()


@given(
    st.one_of(
        st.text("0123456789", min_size=6, max_size=17),
        st.sampled_from(["15550101111\n", "15550101111\x00", "1234567٢"]),
    )
)
def test_raw_project_requires_ascii_e164_recipient(digits: str) -> None:
    recipient = "+" + digits
    raw = (
        '{"projectId":"one","projectSecret":"private",'
        '"recipient":null,"\\u0072ecipient":' + json.dumps(recipient) + "}"
    )
    with TemporaryDirectory() as directory:
        path = Path(directory) / "project"
        path.touch(0o600)
        path.write_text(raw)
        if (
            digits.isascii()
            and digits.isdigit()
            and 8 <= len(digits) <= 15
            and digits[0] != "0"
        ):
            assert Project.load(path).recipient == recipient
        else:
            with pytest.raises(PhotonError):
                Project.load(path)


def test_private_file_boundary_and_failed_save_preserve_pair(
    tmp_path: Path,
) -> None:
    path = tmp_path / "config" / "photon-mcp" / "photon.json"
    pair = Project.model_validate(PAIR)
    pair.save(path)
    assert path.stat().st_mode & 0o777 == 0o600
    assert json.loads(path.read_bytes()) == PAIR
    path.write_bytes(path.read_bytes().ljust(65536))
    assert (
        Settings.load(
            {
                "HOME": str(tmp_path),
                "XDG_CONFIG_HOME": str(tmp_path / "config"),
            }
        ).pair
        == pair
    )
    oversized = Project.from_env(
        {**CREDENTIALS, "PHOTON_PROJECT_SECRET": "x" * 65536}, PHONE
    )
    with pytest.raises(PhotonError):
        oversized.save(path)
    assert Project.load(path) == pair
    path.write_bytes(path.read_bytes() + b" ")
    with pytest.raises(PhotonError):
        Project.load(path)


def test_private_files_reject_links_and_non_owner_access(
    tmp_path: Path,
) -> None:
    path = tmp_path / "project"
    Project.model_validate(PAIR).save(path)
    link = tmp_path / "alias"
    link.symlink_to(path)
    with pytest.raises(PhotonError):
        Project.load(link)
    for bit in range(6):
        path.chmod(0o600 | (1 << bit))
        with pytest.raises(PhotonError):
            Project.load(path)


@pytest.mark.parametrize(
    "target",
    [
        "",
        "[::1",
        "host:65536",
        "host:0",
        "user@host",
        "host/path",
        "host:443\n",
        "host name",
        "https://example.org",
    ],
)
def test_endpoint_must_be_host_and_optional_port(target: str) -> None:
    with pytest.raises(PhotonError):
        address(target)

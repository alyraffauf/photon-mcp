"""Load one pairing from a private file or the environment."""

import hashlib
import json
import os
import re
import stat
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.parse import urlsplit

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    ValidationError,
    field_validator,
)
from pydantic.alias_generators import to_camel

from photon_mcp.cloud import canonical_origin
from photon_mcp.errors import AccessDeniedError, PhotonError

E164 = r"^\+[1-9][0-9]{7,14}$"
PROJECT_ID = r"^[a-zA-Z0-9_-]{1,256}$"
MAX_FILE = 65536
SPECTRUM = "https://spectrum.photon.codes"
SHARED = "imessage.spectrum.photon.codes:443"


class _MissingFileError(PhotonError):
    """Only a missing default project permits environment fallback."""


def private_file(path: Path) -> bytes:
    """Read the same regular, owner-private file that we inspect."""
    try:
        return _read_private(path)
    except FileNotFoundError:
        raise _MissingFileError("Cannot open Photon credential file") from None
    except OSError:
        raise PhotonError("Cannot open Photon credential file") from None


def _read_private(path: Path) -> bytes:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077:
            raise PhotonError("Expected a regular file with mode 0600")
        data = stream.read(MAX_FILE + 1)
    if len(data) > MAX_FILE:
        raise PhotonError("Credential file exceeds 64 KiB")
    return data


class Project(BaseModel):
    """An Albedo-compatible Spectrum pairing. No daemon session is required."""

    model_config = ConfigDict(
        alias_generator=to_camel,
        populate_by_name=True,
        frozen=True,
        hide_input_in_errors=True,
    )
    project_id: str = Field(pattern=PROJECT_ID)
    project_secret: SecretStr = Field(min_length=1)
    recipient: str | None = Field(pattern=E164)
    assigned_number: str | None = Field(default=None, pattern=E164)
    session: str = Field(default="photon-mcp", min_length=1)

    @field_validator("project_secret")
    @classmethod
    def utf8_secret(cls, secret: SecretStr) -> SecretStr:
        # SecretStr can hold lone surrogates that cannot be saved and reloaded.
        try:
            secret.get_secret_value().encode()
        except UnicodeEncodeError:
            raise PhotonError("Expected a UTF-8 project secret") from None
        return secret

    @classmethod
    def load(cls, path: Path) -> Project:
        try:
            project = cls.model_validate_json(private_file(path))
        except ValidationError:
            raise PhotonError("Invalid Photon project file") from None
        project.require_pairing()
        return project

    @classmethod
    def if_present(cls, path: Path) -> Project | None:
        try:
            return cls.load(path)
        except _MissingFileError:
            return None

    @classmethod
    def from_env(cls, env: Environment, recipient: str | None) -> Project:
        try:
            return cls(
                project_id=env.get("PHOTON_PROJECT_ID", ""),
                project_secret=SecretStr(env.get("PHOTON_PROJECT_SECRET", "")),
                recipient=recipient,
                assigned_number=env.get("PHOTON_ASSIGNED_NUMBER") or None,
            )
        except ValidationError:
            raise PhotonError(
                "Check Spectrum project credentials and E.164 numbers"
            ) from None

    def require_pairing(self) -> None:
        if self.recipient is None:
            raise PhotonError("A saved pairing must specify a recipient")

    def save(self, path: Path) -> None:
        self.require_pairing()
        fields = self.model_dump(by_alias=True)
        fields["projectSecret"] = self.project_secret.get_secret_value()
        data = json.dumps(fields).encode() + b"\n"
        if len(data) > MAX_FILE:
            raise PhotonError("Credential file exceeds 64 KiB")
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with NamedTemporaryFile(
            dir=path.parent, delete_on_close=False
        ) as temp:
            temp.write(data)
            temp.close()
            Path(temp.name).replace(path)


def address(value: str) -> str:
    """Allow host[:port] targets, including bracketed IPv6."""
    try:
        target = urlsplit("//" + value)
        port = target.port
        host = target.hostname
    except ValueError:
        raise PhotonError("Invalid iMessage server address") from None
    if not host or not re.fullmatch(r"[\w.:-]+", host, re.ASCII):
        raise PhotonError("Expected an iMessage host and optional port")
    literal = f"[{host}]" if ":" in host else host
    canonical = literal if port is None else f"{literal}:{port}"
    if value.lower() != canonical or port == 0:
        raise PhotonError("Expected an iMessage host and optional port")
    return f"{literal}:{port or 443}"


@dataclass(frozen=True, slots=True)
class Advanced:
    endpoint: str
    recipient: str | None
    token: SecretStr = field(repr=False)
    session: str = "photon-mcp"
    token_file: Path | None = None


type Pairing = Advanced | Project
type Environment = Mapping[str, str]


def _read_token(path: Path) -> SecretStr:
    try:
        return SecretStr(private_file(path).decode().strip())
    except UnicodeError:
        raise PhotonError("Expected a UTF-8 token file") from None


def _advanced(env: Environment, recipient: str | None) -> Advanced:
    endpoint = env.get("PHOTON_ADDRESS") or env.get("ALBEDO_PHOTON_ADDRESS")
    token_file = env.get("PHOTON_TOKEN_FILE") or env.get(
        "ALBEDO_PHOTON_TOKEN_FILE"
    )
    path = Path(token_file) if token_file else None
    value = env.get("PHOTON_TOKEN") or env.get("IMESSAGE_TOKEN", "")
    token = _read_token(path) if path else SecretStr(value.strip())
    if not endpoint or not token:
        raise PhotonError("Set PHOTON_ADDRESS and a Photon token")
    if recipient is not None and not (
        re.fullmatch(E164, recipient)
        or re.fullmatch(r"[^@\s;]+@[^@\s;]+", recipient)
    ):
        raise PhotonError("Set PHOTON_RECIPIENT to an E.164 number or email")
    return Advanced(
        address(endpoint),
        recipient,
        token,
        env.get("ALBEDO_PHOTON_SESSION_ID") or "photon-mcp",
        path,
    )


def default_project(env: Environment) -> Path:
    if path := env.get("PHOTON_PROJECT_FILE"):
        return Path(path)
    root = env.get("XDG_CONFIG_HOME") or Path(env["HOME"]) / ".config"
    return Path(root) / "photon-mcp" / "photon.json"


def _pairing(env: Environment, *, account: bool) -> Pairing:
    recipient = env.get("PHOTON_RECIPIENT") or env.get(
        "ALBEDO_PHOTON_RECIPIENT"
    )
    if recipient is None and not account:
        raise PhotonError("Set PHOTON_RECIPIENT or run photon-mcp setup")
    if env.get("PHOTON_PROJECT_ID") or env.get("PHOTON_PROJECT_SECRET"):
        return Project.from_env(env, recipient)
    return _advanced(env, recipient)


@dataclass(frozen=True, slots=True)
class Settings:
    pair: Pairing
    state: Path
    spectrum: str = SPECTRUM
    shared: str = SHARED
    ca_file: Path | None = None
    project_file: Path | None = None

    @classmethod
    def load(cls, env: Environment, *, account: bool = False) -> Settings:
        path = default_project(env)
        saved = (
            Project.load(path)
            if env.get("PHOTON_PROJECT_FILE")
            else Project.if_present(path)
        )
        state = env.get("XDG_STATE_HOME") or Path(env["HOME"]) / ".local/state"
        ca = env.get("PHOTON_CA_FILE") or env.get("SSL_CERT_FILE")
        return cls(
            pair=saved or _pairing(env, account=account),
            state=Path(
                env.get("PHOTON_STATE_DIR") or Path(state) / "photon-mcp"
            ),
            spectrum=canonical_origin(
                env.get("PHOTON_SPECTRUM_HOST") or SPECTRUM
            ),
            shared=address(env.get("SPECTRUM_IMESSAGE_ADDRESS") or SHARED),
            ca_file=Path(ca) if ca else None,
            project_file=path if saved else None,
        )

    @property
    def scope(self) -> str:
        """Keep receipts and cursors apart across lines and sessions."""
        return self.scope_for(None)

    def scope_for(self, assigned: str | None) -> str:
        pair = self.pair
        identity = (
            (self.spectrum, pair.project_id, assigned or pair.assigned_number)
            if isinstance(pair, Project)
            else (pair.endpoint, pair.token.get_secret_value())
        )
        recipient = pair.recipient.casefold() if pair.recipient else None
        fields = (*identity, recipient, pair.session)
        return hashlib.sha256(json.dumps(fields).encode()).hexdigest()

    @property
    def discovers_line(self) -> bool:
        return (
            isinstance(self.pair, Project)
            and self.pair.recipient is not None
            and self.pair.assigned_number is None
        )

    def check_pairing(self) -> None:
        try:
            if isinstance(self.pair, Advanced):
                path = self.pair.token_file
                if not path or _read_token(path) == self.pair.token:
                    return
            elif (
                not self.project_file
                or Project.load(self.project_file) == self.pair
            ):
                return
        except PhotonError:
            raise AccessDeniedError(
                "Cannot verify the saved pairing"
            ) from None
        raise AccessDeniedError("Photon pairing changed. Restart the server.")

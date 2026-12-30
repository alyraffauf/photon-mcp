"""Process inputs for the server and setup command."""

import os
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path


def environment() -> Mapping[str, str]:
    env = dict(os.environ)  # noqa: TID251
    if not env.get("HOME"):
        env["HOME"] = str(Path.home())  # noqa: TID251
    return frozendict(env)


def utc_now() -> datetime:
    return datetime.now(UTC)  # noqa: TID251

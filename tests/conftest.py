"""Reproducible property budgets for local runs and extended campaigns."""

from collections.abc import AsyncGenerator
from pathlib import Path

import pytest
from hypothesis import settings
from photon_service import Photon, serve

settings.register_profile(
    "ci", derandomize=True, database=None, deadline=None, print_blob=True
)
settings.register_profile(
    "extended", parent=settings.get_profile("ci"), max_examples=1500
)
settings.load_profile("ci")


@pytest.fixture
async def photon(tmp_path: Path) -> AsyncGenerator[Photon]:
    async with serve(tmp_path) as peer:
        yield peer

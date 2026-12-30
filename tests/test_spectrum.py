"""Assignments and leases against Spectrum's project API."""

import asyncio
from collections.abc import Iterator
from typing import override

import pytest
from hypothesis import given, strategies as st
from spectrum_service import Request, service

from photon_mcp.cloud import Cloud, Response
from photon_mcp.config import Project
from photon_mcp.errors import AccessDeniedError, PhotonError
from photon_mcp.protocol import Object
from photon_mcp.spectrum import Assignment, Spectrum

PHONE = "+15550101111"
LINE = "+15550102222"
PROJECT = Project.from_env(
    {"PHOTON_PROJECT_ID": "one", "PHOTON_PROJECT_SECRET": "two"}, PHONE
)
ACCOUNT = PROJECT.model_copy(update={"recipient": None})


class Plans(Cloud):
    """Return a new scripted payload for every network request."""

    def __init__(self, *values: object) -> None:
        self.values: Iterator[object] = iter(values)
        self.requests = 0

    @override
    async def request(
        self, path: str, auth: str = "", body: Object | None = None
    ) -> Response:
        self.requests += 1
        # Let simultaneous callers enter before this request completes.
        ready = asyncio.Event()
        asyncio.get_running_loop().call_soon(ready.set)
        await ready.wait()
        return Response(200, next(self.values))


def shared(token: object = "first", lifetime: object = 3600) -> Object:
    return {"type": "shared", "token": token, "expiresIn": lifetime}


def dedicated(instance: str, token: str = "chosen") -> Object:
    return {
        "type": "dedicated",
        "numbers": {"wrong": PHONE, instance: "+1 (555) 010-2222"},
        "auth": {instance: token, "wrong": "unrelated"},
        "expiresIn": "3600",
    }


async def test_current_assignment_selects_dedicated_line() -> None:
    users = [
        {"phoneNumber": PHONE, "assignedPhoneNumber": PHONE},
        {
            "phoneNumber": "+1 (555) 010-1111",
            "assignedPhoneNumber": LINE,
            "meta": {"opt_in": True},
        },
    ]
    with service(
        Response(200, {"data": {"users": users}}),
        Response(200, dedicated("node-2")),
    ) as api:
        spectrum = Spectrum(PROJECT, Cloud(api.origin))
        assert await spectrum.resolve() == "node-2"
        assert spectrum.assigned == LINE
        assert await spectrum.token() == "chosen"
        assert api.requests == [
            Request("GET", "/projects/one/users/", "Basic b25lOnR3bw=="),
            Request(
                "POST",
                "/projects/one/imessage/tokens",
                "Basic b25lOnR3bw==",
                {},
            ),
        ]


@given(st.lists(st.tuples(st.booleans(), st.booleans()), max_size=12))
async def test_lookup_prefers_first_opted_in_match(
    entries: list[tuple[bool, bool]],
) -> None:
    users = [
        {
            "phoneNumber": PHONE if matches else LINE,
            "assignedPhoneNumber": f"+1555000{index:04d}",
            "meta": {"opt_in": active},
        }
        for index, (matches, active) in enumerate(entries)
    ]
    matches = [
        Assignment(f"+1555000{index:04d}", active)
        for index, (same_phone, active) in enumerate(entries)
        if same_phone
    ]
    expected = max(matches, key=lambda user: user.opted_in, default=None)
    spectrum = Spectrum(
        PROJECT, Plans({"items": [None, {"phoneNumber": "invalid"}, *users]})
    )
    assert await spectrum.user(register=bool(matches)) == expected


@pytest.mark.parametrize("token", ["bad\n", "ñ"])
async def test_unusable_bearer_does_not_poison_a_retry(token: str) -> None:
    spectrum = Spectrum(ACCOUNT, Plans(shared(token), shared("good")))
    with pytest.raises(AccessDeniedError):
        await spectrum.token()
    assert await spectrum.token() == "good"


@pytest.mark.parametrize(
    "value",
    [
        {},
        shared(0),
        shared(" "),
        shared(lifetime=True),
        shared(lifetime=0),
        shared(lifetime=-1),
        shared(lifetime="NaN"),
        shared(lifetime="inf"),
        shared(lifetime=[]),
        shared(lifetime="soon"),
        shared(lifetime=10**400),
    ],
)
async def test_invalid_lease_does_not_bind_a_plan(value: object) -> None:
    project = ACCOUNT.model_copy(update={"assigned_number": LINE})
    spectrum = Spectrum(project, Plans(value, dedicated("node")))
    with pytest.raises(PhotonError):
        await spectrum.token()
    assert await spectrum.token() == "chosen"


@pytest.mark.parametrize("instance", ["node", "bad.name", "x" * 64])
async def test_dedicated_requires_matching_number_and_valid_instance(
    instance: str,
) -> None:
    assigned = None if instance == "node" else LINE
    project = ACCOUNT.model_copy(update={"assigned_number": assigned})
    spectrum = Spectrum(project, Plans(dedicated(instance)))
    with pytest.raises(AccessDeniedError):
        await spectrum.token()


async def test_shared_lease_cannot_follow_another_line_on_renewal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = 0.0
    monkeypatch.setattr(asyncio.get_running_loop(), "time", lambda: now)
    user = {"phoneNumber": PHONE, "assignedPhoneNumber": LINE}
    changed = {**user, "assignedPhoneNumber": "+15550103333"}
    cloud = Plans(
        [user], shared("first", 10), [changed], [user], shared("last")
    )
    spectrum = Spectrum(PROJECT, cloud)
    assert await spectrum.resolve() is None
    now = 9.0
    with pytest.raises(AccessDeniedError):
        await spectrum.token()
    assert spectrum.assigned == LINE
    assert await spectrum.token() == "last"


@pytest.mark.parametrize(
    ("plan", "renewal", "instance"),
    [
        (shared("first", 10), 9, None),
        (shared("first", 400), 370, None),
        (dedicated("original", "first"), 3570, "original"),
    ],
)
async def test_concurrent_calls_share_renewal_and_reject_changed_route(
    monkeypatch: pytest.MonkeyPatch,
    plan: Object,
    renewal: int,
    instance: str | None,
) -> None:
    now = 0.0
    monkeypatch.setattr(asyncio.get_running_loop(), "time", lambda: now)
    project = ACCOUNT.model_copy(update={"assigned_number": LINE})
    last = dedicated(instance, "last") if instance else shared("last")
    cloud = Plans(plan, dedicated("node"), last)
    spectrum = Spectrum(project, cloud)
    assert await spectrum.resolve() == instance
    now = renewal - 0.01
    assert await spectrum.token() == "first"
    now = renewal
    with pytest.raises(AccessDeniedError):
        await spectrum.token()
    assert (
        await asyncio.gather(*(spectrum.token() for _ in range(8)))
        == ["last"] * 8
    )
    assert cloud.requests == 3

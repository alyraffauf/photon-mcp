"""Route selection, chat admission, and concurrent conversation actions."""

import asyncio
from contextlib import aclosing
from dataclasses import replace
from pathlib import Path

import grpc
import pytest
from photon_service import CHAT, PHONE, SERVICE, Failure, Photon
from spectrum_service import service

from photon_mcp import connection
from photon_mcp.cloud import Response
from photon_mcp.config import Settings
from photon_mcp.connection import Connection
from photon_mcp.errors import AccessDeniedError, PhotonError
from photon_mcp.ledger import Ledger
from photon_mcp.outbox import Outbox
from photon_mcp.pairing import status
from photon_mcp.protocol import Object
from photon_mcp.transport import GrpcTransport, Token


async def test_failed_chat_resolution_is_not_published_to_waiters(
    photon: Photon,
) -> None:
    direct: Object = {"guid": CHAT, "service": SERVICE}
    participant = {"service": SERVICE, "address": PHONE}
    invalid = [
        {},
        {**direct, "guid": ""},
        {**direct, "guid": "unknown"},
        {**direct, "guid": "any;-;+15550102222"},
        {
            **direct,
            "guid": "iMessage;-;+15550102222",
            "participants": [participant],
        },
        {**direct, "chatIdentifier": "+15550102222"},
        {**direct, "groupId": "group"},
        {**direct, "isGroup": True},
        {**direct, "service": "CHAT_SERVICE_TYPE_SMS"},
        {**direct, "participants": [participant, participant]},
        {**direct, "participants": [{**participant, "address": "other"}]},
        {**direct, "participants": [{"address": PHONE}]},
    ]
    async with aclosing(Connection(photon.settings)) as session:
        for chat in invalid:
            photon.responses["CreateChat"] = {"chat": chat}
            with pytest.raises(PhotonError):
                await session.line()

        photon.calls.clear()
        photon.responses["CreateChat"] = {"chat": direct}
        lines = await asyncio.gather(*(session.line() for _ in range(8)))
        assert {line.chat for line in lines} == {CHAT}
        assert photon.calls == [
            ("CreateChat", {"addresses": [PHONE], "service": SERVICE})
        ]

    photon.responses["CreateChat"] = {
        "chat": {**direct, "guid": "opaque", "chatIdentifier": PHONE}
    }
    async with aclosing(Connection(photon.settings)) as session:
        assert (await session.line()).chat == "opaque"


def typing_changes(photon: Photon) -> list[bool]:
    return [
        bool(fields.get("isTyping"))
        for method, fields in photon.calls
        if method == "SetTyping"
    ]


async def test_typing_clear_waits_for_in_flight_activation(
    photon: Photon,
) -> None:
    entered, release = asyncio.Event(), asyncio.Event()
    photon.pause["SetTyping"] = (entered, release)
    async with (
        asyncio.timeout(5),
        aclosing(Connection(photon.settings)) as line,
    ):
        async with asyncio.TaskGroup() as group:
            group.create_task(line.typing(active=True))
            await entered.wait()
            group.create_task(line.stop_typing())
            release.set()
        assert typing_changes(photon) == [True, False]


@pytest.mark.parametrize("cleanup", ["reply", "shutdown"])
async def test_cancelled_activation_is_cleared(
    photon: Photon, cleanup: str
) -> None:
    entered, release = asyncio.Event(), asyncio.Event()
    photon.pause["SetTyping"] = (entered, release)
    async with (
        asyncio.timeout(5),
        aclosing(Connection(photon.settings)) as session,
    ):
        task = asyncio.create_task(session.typing(active=True))
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        release.set()
        if cleanup == "reply":
            photon.responses["SendTextMessage"] = {"message": {"guid": "sent"}}
            ledger = Ledger(photon.settings)
            ledger.remember([("msg", [])])
            assert await Outbox(session, ledger).reply("msg", "hi") == "sent"
            assert typing_changes(photon) == [True, False]
    assert typing_changes(photon) == [True, False]


_REFUSED = Failure(grpc.StatusCode.INVALID_ARGUMENT, "invalidArgument")
_LOST = Failure(grpc.StatusCode.UNAVAILABLE, "offline")


@pytest.mark.parametrize(
    ("activate", "failure", "expected"),
    [
        (True, _REFUSED, [True]),
        (True, _LOST, [True, False]),
        (False, _REFUSED, [True, False, False]),
        (False, _LOST, [True, False, False]),
    ],
)
async def test_shutdown_clears_any_possibly_active_indicator(
    photon: Photon, failure: Failure, expected: list[bool], *, activate: bool
) -> None:
    async with aclosing(Connection(photon.settings)) as session:
        if not activate:
            await session.typing(active=True)
        photon.failures["SetTyping"] = failure
        with pytest.raises(PhotonError):
            await session.typing(active=activate)
        photon.failures.clear()
    assert typing_changes(photon) == expected


async def test_status_opens_only_a_paired_chat(photon: Photon) -> None:
    assert await status(photon.settings) == {
        "recipient": PHONE,
        "chat_guid": CHAT,
    }
    photon.env.pop("PHOTON_RECIPIENT")
    account = Settings.load(photon.env, account=True)
    with pytest.raises(PhotonError):
        await Connection(account).line()
    photon.responses["GetChatCount"] = {"count": "9007199254740993"}
    assert await status(account) == {"chat_count": "9007199254740993"}
    assert [method for method, _ in photon.calls] == [
        "CreateChat",
        "GetChatCount",
    ]


async def test_missing_private_ca_aborts_before_the_first_rpc(
    photon: Photon, tmp_path: Path
) -> None:
    settings = replace(photon.settings, ca_file=tmp_path / "absent")
    with pytest.raises(PhotonError):
        await status(settings)
    assert not photon.calls


@pytest.mark.parametrize("plan", ["shared", "dedicated"])
async def test_spectrum_selects_the_route_for_the_assigned_line(
    photon: Photon, monkeypatch: pytest.MonkeyPatch, plan: str
) -> None:
    assigned = "+15550108888"
    routes: list[str] = []

    class LocalTransport(GrpcTransport):
        def __init__(
            self, endpoint: str, token: Token, ca: bytes | None
        ) -> None:
            routes.append(endpoint)
            super().__init__(photon.env["PHOTON_ADDRESS"], token, ca)

    monkeypatch.setattr(connection, "GrpcTransport", LocalTransport)
    user = {"phoneNumber": PHONE, "assignedPhoneNumber": assigned}
    auth: Object = {"type": plan, "expiresIn": 7200}
    if plan == "shared":
        auth["token"] = "local"
    else:
        auth["numbers"] = {"first": "+15550107777", "second": assigned}
        auth["auth"] = {"first": "other", "second": "local"}
    with service(Response(200, [user]), Response(200, auth)) as cloud:
        env = {
            **photon.env,
            "PHOTON_SPECTRUM_HOST": cloud.origin,
            "PHOTON_PROJECT_ID": "project",
            "PHOTON_PROJECT_SECRET": "fixture",
            "SPECTRUM_IMESSAGE_ADDRESS": "shared.example.org:443",
        }
        async with aclosing(Connection(Settings.load(env))) as session:
            line = await session.line()
            assert (line.assigned, line.chat) == (assigned, CHAT)
            await session.typing(active=True)

    actions = [method for method, _ in photon.calls]
    if plan == "shared":
        assert routes == ["shared.example.org:443"]
        assert actions == ["SetTyping", "SetTyping"]
    else:
        assert routes == ["second.imsg.photon.codes:443"]
        assert actions == ["CreateChat", "SetTyping", "SetTyping"]
    assert photon.calls[-1][1] == {"chatGuid": CHAT}


async def test_discovered_line_survives_restart_and_blocks_reassignment(
    photon: Photon,
) -> None:
    first, second = "+15550101111", "+15550102222"

    def user(number: str) -> Response:
        return Response(
            200, [{"phoneNumber": PHONE, "assignedPhoneNumber": number}]
        )

    token = Response(
        200, {"type": "shared", "token": "local", "expiresIn": 3600}
    )
    with service(
        user(first),
        token,
        user(second),
        token,
        user(second),
        user(second),
        token,
    ) as cloud:
        env = {
            **photon.env,
            "PHOTON_SPECTRUM_HOST": cloud.origin,
            "SPECTRUM_IMESSAGE_ADDRESS": photon.env["PHOTON_ADDRESS"],
            "PHOTON_PROJECT_ID": "project",
            "PHOTON_PROJECT_SECRET": "fixture",
        }
        auto = Settings.load(env)
        pinned = Settings.load({**env, "PHOTON_ASSIGNED_NUMBER": first})
        changed = Settings.load({**env, "PHOTON_ASSIGNED_NUMBER": second})
        photon.responses["SendTextMessage"] = {"message": {"guid": "one"}}
        async with aclosing(Connection(auto)) as session:
            ledger = Ledger(auto)
            assert await Outbox(session, ledger).send("hi", key="k") == "one"
            assert await session.scope() == pinned.scope
            ledger.remember([("incoming", ["photo"])])
        Ledger(pinned).require_photo("incoming", "photo")
        for settings in (auto, pinned):
            async with aclosing(Connection(settings)) as session:
                outbox = Outbox(session, Ledger(settings))
                with pytest.raises(AccessDeniedError):
                    await outbox.reply("incoming", "hello")
        async with aclosing(Connection(changed)) as session:
            outbox = Outbox(session, Ledger(changed))
            with pytest.raises(PhotonError, match="Unknown"):
                await outbox.reply("incoming", "hello")
            photon.responses["SendTextMessage"] = {"message": {"guid": "two"}}
            assert await outbox.send("hi", key="k") == "two"
            assert await session.scope() != pinned.scope
    async with aclosing(Connection(auto)) as offline:
        assert await Outbox(offline, Ledger(auto)).send("hi", key="k") == "one"
    assert [name for name, _ in photon.calls] == ["SendTextMessage"] * 2


async def test_tls_rejects_an_untrusted_peer_before_any_call(
    photon: Photon,
) -> None:
    with pytest.raises(PhotonError):
        await status(replace(photon.settings, ca_file=None))
    assert not photon.calls

"""A local TLS peer that speaks the pinned v1 API using protobuf directly."""

import asyncio
from collections.abc import AsyncGenerator, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from importlib.resources import files
from pathlib import Path

import grpc
import trustme
from google.protobuf.descriptor import MethodDescriptor, ServiceDescriptor
from google.protobuf.descriptor_pb2 import FileDescriptorSet
from google.protobuf.descriptor_pool import DescriptorPool
from google.protobuf.json_format import MessageToDict, ParseDict
from google.protobuf.message_factory import GetMessageClass
from grpc import aio

from photon_mcp.config import Settings
from photon_mcp.protocol import Object

PHONE = "+15550109999"
CHAT = f"any;-;{PHONE}"
SERVICE = "CHAT_SERVICE_TYPE_IMESSAGE"


def services() -> Iterator[ServiceDescriptor]:
    source = files("photon_mcp") / "protocol" / "imessage.pb"
    pool = DescriptorPool()
    for schema in FileDescriptorSet.FromString(source.read_bytes()).file:
        file = pool.AddSerializedFile(schema.SerializeToString())
        yield from file.services_by_name.values()


@dataclass(frozen=True, slots=True)
class Failure:
    code: grpc.StatusCode
    reason: str


@dataclass(slots=True)
class Photon:
    env: dict[str, str]
    calls: list[tuple[str, Object]] = field(default_factory=list)
    failures: dict[str, Failure] = field(default_factory=dict)
    responses: dict[str, Object] = field(default_factory=dict)
    streams: dict[str, list[Object]] = field(default_factory=dict)
    history: list[Object] = field(default_factory=list)
    pause: dict[str, tuple[asyncio.Event, asyncio.Event]] = field(
        default_factory=dict
    )
    closed: asyncio.Queue[str] = field(default_factory=asyncio.Queue)

    @property
    def settings(self) -> Settings:
        return Settings.load(self.env)

    def frames(self, name: str, fields: Object) -> list[Object]:
        if name != "CatchUpEvents":
            return self.streams[name]
        start = int(str(fields.get("afterSequence", "-1")))
        head = self.history[-1]["sequence"] if self.history else "0"
        return [
            *(
                item
                for item in self.history
                if int(str(item["sequence"])) > start
            ),
            {"complete": {"headSequence": head}},
        ]

    async def _wait_if_paused(self, name: str) -> None:
        if barrier := self.pause.get(name):
            entered, release = barrier
            entered.set()
            try:
                await release.wait()
            except asyncio.CancelledError:
                self.closed.put_nowait(name)
                raise

    def handler(
        self, method: MethodDescriptor
    ) -> grpc.RpcMethodHandler[bytes, bytes]:
        name = method.name
        request = GetMessageClass(method.input_type)
        response = GetMessageClass(method.output_type)

        async def accept(
            raw: bytes, context: aio.ServicerContext[bytes, bytes]
        ) -> Object:
            metadata = context.invocation_metadata()
            if (
                not metadata
                or dict(metadata).get("authorization") != "Bearer local"
            ):
                await context.abort(grpc.StatusCode.UNAUTHENTICATED)
            fields = MessageToDict(request.FromString(raw))
            self.calls.append((name, fields))
            await self._wait_if_paused(name)
            if answer := self.failures.get(name):
                await context.abort(
                    answer.code,
                    "private detail",
                    (("error-code", answer.reason),),
                )
            return fields

        async def unary(
            raw: bytes, context: aio.ServicerContext[bytes, bytes]
        ) -> bytes:
            await accept(raw, context)
            return ParseDict(
                self.responses.get(name, {}), response()
            ).SerializeToString()

        async def stream(
            raw: bytes, context: aio.ServicerContext[bytes, bytes]
        ) -> AsyncGenerator[bytes]:
            fields = await accept(raw, context)
            try:
                for frame in self.frames(name, fields):
                    yield ParseDict(frame, response()).SerializeToString()
                if name.startswith(("Subscribe", "Watch")):
                    await asyncio.Event().wait()
            finally:
                self.closed.put_nowait(name)

        if method.server_streaming:
            return grpc.unary_stream_rpc_method_handler(stream)
        return grpc.unary_unary_rpc_method_handler(unary)


@asynccontextmanager
async def serve(directory: Path) -> AsyncGenerator[Photon]:
    root = trustme.CA()
    cert = root.issue_cert("127.0.0.1")
    ca_file = directory / "root.pem"
    root.cert_pem.write_to_path(ca_file)
    server = aio.server()
    key = cert.private_key_pem.bytes()
    chain = cert.cert_chain_pems[0].bytes()
    credentials = grpc.ssl_server_credentials([(key, chain)])
    port = server.add_secure_port("127.0.0.1:0", credentials)
    peer = Photon(
        {
            "HOME": str(directory),
            "PHOTON_ADDRESS": f"127.0.0.1:{port}",
            "PHOTON_TOKEN": "local",
            "PHOTON_RECIPIENT": PHONE,
            "PHOTON_CA_FILE": str(ca_file),
        }
    )
    peer.responses["CreateChat"] = {
        "chat": {
            "guid": CHAT,
            "service": SERVICE,
            "participants": [{"address": PHONE, "service": SERVICE}],
        }
    }
    server.add_generic_rpc_handlers(
        [
            grpc.method_handlers_generic_handler(
                service.full_name,
                {
                    method.name: peer.handler(method)
                    for method in service.methods
                },
            )
            for service in services()
        ]
    )
    await server.start()
    try:
        yield peer
    finally:
        await server.stop(None)

"""Photon v1 descriptors are the shared contract for gRPC and tool schemas."""

import re
from importlib.resources import files

from google.protobuf.descriptor import (
    Descriptor,
    FieldDescriptor,
    MethodDescriptor,
)
from google.protobuf.descriptor_pb2 import FileDescriptorSet
from google.protobuf.descriptor_pool import DescriptorPool
from google.protobuf.json_format import MessageToDict, ParseDict, ParseError
from google.protobuf.message import DecodeError
from google.protobuf.message_factory import GetMessageClass

from photon_mcp.errors import PhotonError

type Object = dict[str, object]


def _methods() -> frozendict[str, MethodDescriptor]:
    schema = (
        files(__package__).joinpath("protocol", "imessage.pb").read_bytes()
    )
    pool = DescriptorPool()
    methods: dict[str, MethodDescriptor] = {}
    for definition in FileDescriptorSet.FromString(schema).file:
        file = pool.AddSerializedFile(definition.SerializeToString())
        for service in file.services_by_name.values():
            methods.update(service.methods_by_name)
    return frozendict(methods)


METHODS = _methods()
_URLSAFE = str.maketrans("+/", "-_")


def _prepare(schema: Descriptor, fields: Object) -> Object:
    """Protobuf's URL-safe decoder drops malformed bytes and warns on +/."""
    result = fields.copy()
    for key, value in fields.items():
        field = schema.fields_by_camelcase_name.get(
            key
        ) or schema.fields_by_name.get(key)
        if field is None:
            continue  # ParseDict reports unrecognized fields.
        if field.type == FieldDescriptor.TYPE_BYTES and isinstance(value, str):
            data = value.translate(_URLSAFE)
            if not re.fullmatch(r"[a-zA-Z0-9_-]*={0,2}", data) or (
                data.endswith("=") and len(data) % 4
            ):
                raise PhotonError(f"Invalid base64 in {field.json_name}")
            result[key] = data
        elif nested := field.message_type:
            if isinstance(value, dict):
                result[key] = _prepare(nested, value)
            elif isinstance(value, list):
                result[key] = [
                    _prepare(nested, item) if isinstance(item, dict) else item
                    for item in value
                ]
    return result


def encode(schema: Descriptor, fields: Object) -> bytes:
    message = GetMessageClass(schema)()
    try:
        ParseDict(_prepare(schema, fields), message)
    except ParseError, ValueError, TypeError, OverflowError:
        raise PhotonError(f"Invalid {schema.name} fields") from None
    return message.SerializeToString()


def decode(schema: Descriptor, data: bytes) -> Object:
    try:
        message = GetMessageClass(schema).FromString(data)
        fields = MessageToDict(
            message, always_print_fields_with_no_presence=True
        )
    except DecodeError, ValueError, OverflowError:
        raise PhotonError(f"Invalid {schema.name} response") from None
    return fields

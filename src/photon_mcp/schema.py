"""Translate the pinned Photon request descriptors into strict MCP inputs."""

from google.protobuf.descriptor import Descriptor, FieldDescriptor

from photon_mcp.protocol import Object

_OPTIONAL = {"formatting", "includeArchived"}
_NOTES = frozendict(
    {
        "clientMessageId": "Use the same ID when retrying this operation.",
        "chatGuid": "Photon chat GUID, not a bare phone number or email.",
        "targetPartIndex": "Bubble index. Omit for the whole message.",
        "formatting": "Rich text ranges use UTF-16 code units.",
        "pageToken": "nextPageToken returned by the previous page.",
        "address": "E.164 phone number or email.",
    }
)


def _scalar(field: FieldDescriptor) -> Object:
    if enum := field.enum_type:
        return {"type": "string", "enum": [v.name for v in enum.values]}
    if child := field.message_type:
        if child.full_name == "google.protobuf.Timestamp":
            return {"type": "string", "format": "date-time"}
        return parameters(child)
    return _primitive(field)


def _primitive(field: FieldDescriptor) -> Object:
    match field.type:
        case FieldDescriptor.TYPE_BYTES:
            return {
                "type": "string",
                "contentEncoding": "base64",
                "description": "Base64 bytes. No data URL prefix.",
                "minLength": 1,
            }
        case FieldDescriptor.TYPE_STRING:
            return {"type": "string"}
        case FieldDescriptor.TYPE_BOOL:
            return {"type": "boolean"}
        case FieldDescriptor.TYPE_DOUBLE:
            return {"type": "number"}
        case FieldDescriptor.TYPE_INT32:
            return {
                "type": "integer",
                "minimum": -(2**31),
                "maximum": 2**31 - 1,
            }
        case FieldDescriptor.TYPE_INT64:
            # Some JSON Schema validators match $ before a final newline.
            return {
                "type": "string",
                "pattern": r"^-?[0-9]+$",
                "not": {"pattern": r"\s"},
            }
        case _:
            raise ValueError(
                f"Unknown Photon field type for {field.full_name}"
            )


def _property(field: FieldDescriptor) -> Object:
    schema = _scalar(field)
    if field.is_repeated:
        schema = {"type": "array", "items": schema}
        if field.json_name != "formatting":
            schema["minItems"] = 1
    if note := _NOTES.get(field.json_name):
        schema["description"] = note
    return schema


def parameters(message: Descriptor) -> Object:
    """The Advanced SDK accepts uploaded GUIDs, never server-local paths."""
    fields = [f for f in message.fields if f.name != "attachment_path"]
    required = [
        f.json_name
        for f in fields
        if f.containing_oneof is None and f.json_name not in _OPTIONAL
    ]
    schema: Object = {
        "type": "object",
        "properties": {f.json_name: _property(f) for f in fields},
        "additionalProperties": False,
    }
    if message.name == "AttachmentRef":
        required.append("attachmentGuid")
    if message.name == "MessagePart":
        schema["oneOf"] = [
            {"required": ["text"]},
            {"required": ["attachment"]},
        ]
    if required:
        schema["required"] = required
    return schema

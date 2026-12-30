"""Opt-in FastMCP tools for the whole Advanced iMessage account."""

import uuid
from typing import Annotated, Literal, override

from fastmcp import FastMCP
from fastmcp.tools import Tool, ToolResult
from jsonschema import Draft202012Validator
from mcp_types import ToolAnnotations
from pydantic import Field, InstanceOf
from pydantic.alias_generators import to_snake

from photon_mcp.connection import Connection
from photon_mcp.errors import PhotonError
from photon_mcp.media import AttachmentPages
from photon_mcp.protocol import METHODS, Object
from photon_mcp.schema import parameters

_DESCRIPTIONS = frozendict(
    {
        "GetAddressInfo": "Look up the known services for an address.",
        "GetFocusStatus": "Check if Focus is silencing an address.",
        "GetIMessageAvailability": "Check whether an address uses iMessage.",
        "GetAttachmentInfo": "Inspect attachment metadata and transfer state.",
        "UploadAttachment": "Upload a file and optional Live Photo companion.",
        "CreateChat": "Create or resolve a chat, optionally with a message.",
        "MarkChatRead": "Mark an entire chat read.",
        "SetBackground": "Set a chat background from image bytes.",
        "SetPresetBackground": "Apply an Apple background preset.",
        "RemoveBackground": "Clear the chat background.",
        "ShareContactInfo": "Share your contact details with this chat.",
        "SetTyping": "Set or clear the typing indicator for a chat.",
        "GetChat": "Fetch a chat, participants and last message by GUID.",
        "GetChatCount": "Count chats, optionally including archived chats.",
        "HasBackground": "Check whether a chat has a custom background.",
        "SetDisplayName": "Rename a group conversation.",
        "AddParticipants": "Invite addresses to a group conversation.",
        "RemoveParticipants": "Remove addresses from a group conversation.",
        "LeaveGroup": "Leave a group conversation.",
        "SetIcon": "Set a group icon from image bytes.",
        "RemoveIcon": "Clear the group icon.",
        "GetIcon": "Read the group icon as base64 and a MIME type.",
        "ListSharedFriendLocations": "List locations friends share with you.",
        "GetSharedFriendLocation": "Read a friend's shared location.",
        "RequestFriendLocationSharing": "Request location sharing.",
        "SendTextMessage": "Send styled text with effects or a reply.",
        "SendAttachmentMessage": "Send one uploaded attachment by GUID.",
        "SendMultipartMessage": "Send a sequence of bubbles atomically.",
        "SendCustomizedMiniAppMessage": "Send a custom iMessage app card.",
        "UpdateCustomizedMiniAppMessage": "Update an app card session.",
        "EditMessage": "Edit a message or an individual bubble.",
        "UnsendMessage": "Retract a sent message or bubble.",
        "SetReaction": "Set or remove a Tapback on a message or bubble.",
        "PlaceSticker": "Place a sticker using normalized coordinates.",
        "NotifySilencedMessage": "Notify a recipient despite Focus mode.",
        "GetMessage": "Look up a message by GUID.",
        "ListRecentMessages": "Page through recent messages across chats.",
        "ListChatMessages": "Page through a chat's messages by time or state.",
        "GetEmbeddedMedia": "Read media embedded in an app or message.",
        "CreatePoll": "Send a poll to a chat.",
        "VotePoll": "Vote for a poll option by its identifier.",
        "UnvotePoll": "Withdraw your vote from a poll.",
        "AddPollOption": "Add a choice to an existing poll.",
        "GetPoll": "Fetch a poll with its choices and votes.",
    }
)


class AccountTool(Tool):
    """One Photon method with the SDK's protobuf JSON argument names."""

    connection: InstanceOf[Connection] = Field(exclude=True, repr=False)
    rpc: str

    @override
    async def run(self, arguments: Object) -> ToolResult:
        validator = Draft202012Validator(self.parameters)
        if error := next(validator.iter_errors(arguments), None):
            raise PhotonError(
                f"Invalid {self.rpc} arguments at {error.json_path}"
            )
        fields = arguments.copy()
        if "client_message_id" in METHODS[self.rpc].input_type.fields_by_name:
            fields.setdefault("clientMessageId", str(uuid.uuid4()))
        api = await self.connection.api()
        result = await api.unary(self.rpc, fields)
        return ToolResult(structured_content=result)


def register(
    server: FastMCP[None], connection: Connection, pages: AttachmentPages
) -> None:
    for name, description in _DESCRIPTIONS.items():
        rpc = METHODS[name]
        read = name.startswith(("Get", "Has", "List"))
        server.add_tool(
            AccountTool(
                name="api_" + to_snake(name.replace("IMessage", "Imessage")),
                description=description,
                parameters=parameters(rpc.input_type),
                annotations=ToolAnnotations(
                    read_only_hint=read, open_world_hint=True
                ),
                rpc=name,
                connection=connection,
            )
        )

    @server.tool(annotations={"readOnlyHint": True})
    async def api_download_attachment(
        attachment_guid: str,
        *,
        component: Literal["primary", "companion"] = "primary",
        offset: Annotated[int, Field(ge=0)] = 0,
        limit: Annotated[int, Field(gt=0, le=512 << 10)] = 128 << 10,
    ) -> Object:
        """Read a base64 page of a Photon attachment or Live Photo companion.

        Use next_offset on the next call. Offsets count decoded bytes.
        """
        return await pages.read(
            await connection.api(),
            attachment_guid,
            primary=component == "primary",
            offset=offset,
            limit=limit,
        )

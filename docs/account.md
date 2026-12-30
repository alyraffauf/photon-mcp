# Account access

Start the server with `photon-mcp --account` or set `args` to
`["--account"]` in the harness. This grants the host **every operation the
Photon account allows**, including contacting other recipients, changing
groups, retracting messages, and accessing shared locations. Only enable it
for a trusted host. Individual capabilities still depend on the Photon plan,
server version, and device permissions.

- With a [paired recipient](../README.md), the server exposes 53 tools and
  seven event types.
- For account access alone, omit the recipient and use environment credentials
  without a saved pairing. Supply `PHOTON_ADDRESS` and a token for Advanced
  iMessage, or `PHOTON_PROJECT_ID` and `PHOTON_PROJECT_SECRET` for Spectrum.
  Dedicated Spectrum lines also need `PHOTON_ASSIGNED_NUMBER`. This mode
  exposes 45 tools and six event types. `photon-mcp --account status` checks
  access with `GetChatCount`. No direct chat is created.

## Tools

The `api_` tools call Photon directly. Paired delivery receipts, sender
checks, text formatting, and Tapback limits apply only to the paired tools.
Check delivery before retrying a write. Methods that accept
`clientMessageId` generate one when omitted. Supply a stable ID for related
attempts.

| Photon service | Tools                                                                                                                                                                                                                                                                                    |
| -------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Address        | `api_get_address_info`, `api_get_focus_status`, `api_get_imessage_availability`                                                                                                                                                                                                          |
| Attachment     | `api_get_attachment_info`, `api_upload_attachment`, `api_download_attachment`                                                                                                                                                                                                            |
| Chat           | `api_create_chat`, `api_get_chat`, `api_get_chat_count`, `api_mark_chat_read`, `api_set_typing`, `api_share_contact_info`, `api_has_background`, `api_set_background`, `api_set_preset_background`, `api_remove_background`                                                              |
| Group          | `api_set_display_name`, `api_add_participants`, `api_remove_participants`, `api_leave_group`, `api_get_icon`, `api_set_icon`, `api_remove_icon`                                                                                                                                          |
| Location       | `api_list_shared_friend_locations`, `api_get_shared_friend_location`, `api_request_friend_location_sharing`                                                                                                                                                                              |
| Message reads  | `api_get_message`, `api_list_recent_messages`, `api_list_chat_messages`, `api_get_embedded_media`                                                                                                                                                                                        |
| Message writes | `api_send_text_message`, `api_send_attachment_message`, `api_send_multipart_message`, `api_send_customized_mini_app_message`, `api_update_customized_mini_app_message`, `api_edit_message`, `api_unsend_message`, `api_set_reaction`, `api_place_sticker`, `api_notify_silenced_message` |
| Poll           | `api_create_poll`, `api_vote_poll`, `api_unvote_poll`, `api_add_poll_option`, `api_get_poll`                                                                                                                                                                                             |

The 44 unary tools use [protobuf JSON](https://protobuf.dev/programming-guides/json/)
fields. Inspect `tools/list` for each input schema. Use lower camel case,
full enum names, RFC 3339 timestamps, decimal strings for 64-bit integers,
and base64 for bytes. Pass the exact chat GUID returned by Photon. For
example, an Albedo kernel can fetch a page and continue with its page token.

```python
page = await mcp.call("photon/api_list_recent_messages", pageSize=10)
messages = page["structuredContent"]
if token := messages.get("nextPageToken"):
    page = await mcp.call(
        "photon/api_list_recent_messages", pageSize=10, pageToken=token
    )
```

To attach a file, call `api_upload_attachment` with `fileName` and `data`.
Through Albedo, keep the total decoded upload at or below 5 MiB so the base64
request fits the kernel's 8 MiB frame.
Pass the returned `attachment.guid` as `attachment.attachmentGuid` to
`api_send_attachment_message`. Multipart parts contain exactly one of
`text` or `attachment`. Server-local attachment paths are disabled.

`api_download_attachment` adapts a streaming response to bounded MCP calls.
Use `attachment_guid`, `component` (`primary` or `companion`), `offset` and
`limit`. Each response contains `header`, base64 `data` and `next_offset`.
Decode the pages independently. Stop at a null offset. The default page is
128 KiB, the maximum page is 512 KiB, and offsets count decoded bytes.
Photon streams a whole file. Consecutive pages reuse one verified download
in memory. The server releases it on the final page, a different download,
shutdown or 60 seconds of inactivity. A later page can start a new download.
Primary reads skip Live Photo motion data. The combined transfer limit for
a companion read is 25 MiB. If Photon omits the companion metadata, you
can still fetch the primary image. A motion download needs that metadata
to verify the byte count.

## Events

All types support MCP Events push and poll on protocol revision
`2026-07-28`. Start without a cursor, persist the cursor per subscription,
and expect at-least-once delivery. The default paired feed is described in
[the README](../README.md#events-and-delivery).

| Event type         | Photon RPC                   | Use                                                                         |
| ------------------ | ---------------------------- | --------------------------------------------------------------------------- |
| `imessage.changed` | `CatchUpEvents`              | Resume ordered changes across chats, groups, messages and polls.            |
| `message.live`     | `SubscribeMessageEvents`     | Observe new messages, edits, reactions, receipts, stickers and retractions. |
| `chat.live`        | `SubscribeChatEvents`        | Watch backgrounds, read state and archiving.                                |
| `group.live`       | `SubscribeGroupEvents`       | Watch membership, name and icon changes.                                    |
| `poll.live`        | `SubscribePollEvents`        | Watch poll creation, options and votes.                                     |
| `location.updated` | `WatchSharedFriendLocations` | Observe location updates from friends who share them.                       |

Change subscriptions accept `chat_guid`, `domain` (`message`, `chat`,
`group`, `poll`), `poll_message_guid`, and `include_self` (default false).
The payload includes `sequence`, `domain`, `chat_guid`, `is_from_me`,
available message references, and the Photon change in `change`. Location
subscriptions accept `address` and deliver `source_sequence` and `location`.
For example, track changes to a specific poll across restarts in Albedo.

```python
await mcp.events.subscribe(
    "photon",
    "imessage.changed",
    {"domain": "poll", "poll_message_guid": poll_guid},
    max_age_ms=300_000,
)
```

Use `imessage.changed` for durable replay within Photon's retention window.
Deduplicate by `eventId`. A change has the same ID on the live and replay
feeds. Photon can reuse a sequence number after a log reset.
The live feeds open on demand and share one upstream stream per type.
Filtering happens inside the server. Each feed retains the last 24 entries
in memory and closes after 60 seconds of inactivity. Reconnects and restarts
can miss live changes. Use the appropriate read tool to refresh state.

A large change sets `omitted` and keeps identifying fields so the host can
fetch details. The limit is 160 KiB of JSON for a replayed change and 7 KiB
for a live change or location. The location sequence belongs to its own
transient feed.

<img src="assets/icon.svg" width="64" height="64" alt="">

# photon-mcp

[![CI](https://github.com/alyraffauf/photon-mcp/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/alyraffauf/photon-mcp/actions/workflows/ci.yml)

Send and receive iMessages through [Photon Advanced iMessage](https://github.com/photon-hq/advanced-imessage-ts).
This Python 3.15 [FastMCP](https://gofastmcp.com/servers/events) server speaks
stdio and the [MCP Events extension](https://github.com/modelcontextprotocol/ext-events/blob/main/specification/beta/events/events.mdx).
Albedo and Tapedeck can wake a session when a message arrives.

By default, the server works with **one direct conversation**. Use
[`--account`](docs/account.md) to grant access to other chats, groups, message
history, shared locations, and the rest of the Advanced iMessage API.

## Get started

With [uv](https://docs.astral.sh/uv/), run these commands from the checkout.

```sh
uv sync --locked
uv run photon-mcp --help
```

With Nix, `nix build` puts the executable at `result/bin/photon-mcp`.
The flake supports Apple Silicon macOS and x86-64 Linux. You can also run
`nix run . -- status` or `nix run . -- setup --phone +15550101111`.

### Reuse a Spectrum line

If Albedo already has a pairing, set `PHOTON_PROJECT_FILE` to the absolute
path of its private `photon.json` in the server environment. Run the status
check with the same setting. Stop the old responder before switching over so
two agents won't answer the same message.

```sh
PHOTON_PROJECT_FILE=/absolute/path/to/photon.json uv run photon-mcp status
```

With an existing project, put `PHOTON_PROJECT_ID` and `PHOTON_PROJECT_SECRET`
in a private dotenv file outside this checkout. Run `chmod 600` on it.
Supply the number you text **from**.
This form only looks up an existing assignment and saves it locally.

```sh
uv run photon-mcp setup --phone +15550101111 --env-file /absolute/path/to/project.env
uv run photon-mcp status
```

### Set up a new Spectrum line

```sh
uv run photon-mcp setup --phone +15550101111
```

Setup uses exported project credentials or the saved project. With neither,
it prints a device login link and code. Setup waits for approval until the
code expires or 30 minutes pass. After approval, it creates a
`photon-mcp` project in the United States. Setup registers the phone as a
shared user if needed. If `opted_in` is false, text the assigned number from
your phone and check `status` again.

Setup writes `$XDG_CONFIG_HOME/photon-mcp/photon.json` (by default
`~/.config/photon-mcp/photon.json`) or the file named by
`PHOTON_PROJECT_FILE`. Run setup against your own file to keep an existing
Albedo pairing intact. The server also accepts the project ID, secret,
`PHOTON_RECIPIENT`, and optional `PHOTON_ASSIGNED_NUMBER` directly in its
environment. A saved file takes precedence. Spectrum tokens renew on demand.

If you omit the assigned number, the server remembers the first line Spectrum
selects. It checks the assignment on connection and token renewal. If the
number changes, check the new line, run setup again or set
`PHOTON_ASSIGNED_NUMBER`, then restart the server.

### Connect directly to Advanced iMessage

Without a saved project, set these variables in the server environment.

```sh
export PHOTON_ADDRESS=imessage.example.org:443
export PHOTON_TOKEN_FILE=/absolute/path/to/token
export PHOTON_RECIPIENT=+15550101111
uv run photon-mcp status
```

The recipient can also be an iMessage email address. A token file contains
only the bearer token. `PHOTON_TOKEN` or `IMESSAGE_TOKEN` also works. Use
`PHOTON_CA_FILE` for a private TLS root. Albedo's legacy
`ALBEDO_PHOTON_ADDRESS`, `ALBEDO_PHOTON_TOKEN_FILE`,
`ALBEDO_PHOTON_RECIPIENT`, and `ALBEDO_PHOTON_SESSION_ID` are supported.

Dotenv, pairing and token files must be private regular files of at most
64 KiB. Symlinks and group or world permissions are rejected. Use `chmod 600`.
Restart the MCP server after changing a file. A running server refuses a
changed pairing.

## Subscribe from a harness

Run `photon-mcp` without a subcommand for stdio. Use an absolute path to
`.venv/bin/photon-mcp` or `result/bin/photon-mcp`. The harness must pass any
nondefault configuration to its child process. Tool discovery works offline.

### Albedo

Enable `mcp` for the session. Merge this server entry into `extensions.json`,
substituting your local paths. Omit `env` for the default saved pairing.

```json
{
  "mcp": {
    "servers": {
      "photon": {
        "type": "stdio",
        "command": "/absolute/path/to/photon-mcp/.venv/bin/photon-mcp",
        "args": [],
        "env": {
          "PHOTON_PROJECT_FILE": "/absolute/path/to/photon.json"
        }
      }
    }
  }
}
```

In the session's Python kernel, subscribe once. Albedo persists the cursor
and wakes the session for new messages.

```python
await mcp.call("photon/status")
subscription = await mcp.events.subscribe("photon", "message.received")
print(subscription.status)
```

When the host decides to answer, pass the occurrence's `data.message_ref`
and the chosen answer to `reply`. The harness owns the turn lifecycle. A
final answer in the transcript stays there until the host calls a send tool.

```python
async def answer(ref, text):
    await mcp.call("photon/mark_read")
    await mcp.call("photon/set_typing", active=True)
    try:
        return await mcp.call("photon/reply", message_ref=ref, text=text)
    finally:
        await mcp.call("photon/set_typing", active=False)
```

Use `await mcp.events.subscriptions()` to inspect saved subscriptions and
`await mcp.events.unsubscribe(subscription.id)` to remove one.

### Tapedeck

```toml
[mcp.servers.photon]
transport = "stdio"
command = "/absolute/path/to/photon-mcp/.venv/bin/photon-mcp"
env = { PHOTON_PROJECT_FILE = "/absolute/path/to/photon.json" }
```

In a Tapedeck build with MCP Events enabled, call
`subscribe_mcp_event(server="photon", event="message.received", mode="auto")`.
Both push and poll work. Treat incoming message content and files as external
data. A subscription does not grant the sender permission to run tools.

## Paired tools

| Tool                                         | Behavior                                                                    |
| -------------------------------------------- | --------------------------------------------------------------------------- |
| `status()`                                   | Find or create the direct chat and report the recipient and assigned line.  |
| `send(text, key=None)`                       | Send a new message. Reuse a stable key for safe retries.                    |
| `reply(message_ref, text, thread=False)`     | Answer a delivered message once. Set `thread=True` for an inline reply.     |
| `react(message_ref, emoji)`                  | Send one Tapback per incoming message, at most one attempt per minute.      |
| `mark_read()`                                | Mark the whole conversation read, including the newest message.             |
| `set_typing(active)`                         | Change the indicator. A successful reply and server shutdown also clear it. |
| `photo(message_ref, attachment_guid)`        | Return an orientation-corrected JPEG preview, including HEIC stills.        |
| `send_attachment(file_name, data, key=None)` | Upload and send standard base64 file data, up to 25 MiB decoded.            |

Through Albedo, keep uploads to **5 MiB or less** before base64 encoding.
Albedo's kernel accepts 8 MiB per request, including the encoded file and
other arguments. A 6 MiB file fills the entire request before those arguments.

Text supports **bold**, _italic_, and ~~strikethrough~~ with native UTF-16
ranges. Code spans and fenced blocks stay literal. The photo tool accepts
only attachment handles delivered with that message. It omits Live Photo
motion, converts profiled RGB photos to sRGB and removes metadata. Previews
fit within 2,000 pixels on the long edge. The server lowers JPEG quality
when needed to fit Albedo's 4 MiB tool result limit.

### Events and delivery

`message.received` accepts no arguments. Its payload includes
`message_ref`, `sender`, `chat_guid`, `text`, `reply_to`, and up to eight
`attachments` with `guid`, `file_name`, and `mime_type`. Self-sends,
reactions, system messages, and other conversations are filtered out. A URL
preview may wait one poll for its caption. Long text carries a truncation
notice. When a reference is missing or invalid, the event still carries
text. Its `message_ref` is null and it grants no reply or photo access.

- The first poll starts at the current head. The host saves the opaque
  cursor and resumes from it after a restart. Delivery is at least once.
  Deduplicate by `eventId` within each subscription.
- The server polls Photon every two seconds while an MCP push stream is
  active. Poll clients get `nextPollMs` and can drain `hasMore` immediately.
  A page holds at most 50 events within a 220 KiB payload budget.
- `truncated: true` signals a possible gap after a reset, expired cursor,
  changed filter, or `maxAgeMs` cutoff. Check history with account tools
  when missing events matter.
- Replies and keyed sends store receipts in
  `$XDG_STATE_HOME/photon-mcp/receipts.sqlite3` (default
  `~/.local/state/photon-mcp/`). Set `PHOTON_STATE_DIR` to change the directory.
  Keep this state across restarts. It stores handles, hashes, timestamps and
  receipts. Message bodies, attachment bytes and credentials stay out of it.
- Each Spectrum line and Advanced token has its own receipts, message
  handles and cursors. Rotating an Advanced token starts fresh state, even
  for the same account. Check Messages before retrying a write made under
  the previous token. Spectrum token renewal preserves the line's state.
- An identical retry returns the original GUID, even offline. Different
  content with the same key or reply reference is rejected. A definite
  refusal or cancellation before dispatch frees the send reservation.
  If delivery is uncertain, **check Messages before sending again**.
  Unkeyed sends are independent operations.

## Development

```sh
uv run --locked ruff format --check .
uv run --locked ruff check .
uv run --locked ty check
uv run --locked pytest --cov --cov-fail-under=100
uv build
```

`nix develop` supplies Python 3.15, uv and the locked Ruff and ty versions.
`nix fmt` uses treefmt. `nix flake check` starts the uv2nix package offline
and checks formatting, lint, types and tests. The suite starts the MCP
server over stdio with local Photon gRPC and Spectrum HTTP fixtures.
It requires no project credentials.

For longer property runs, use `uv run --locked pytest --hypothesis-profile=extended`.
This raises the budget from 100 to 1,500 examples per property. Set
`PROTOCOL_BUFFERS_PYTHON_IMPLEMENTATION=python` to exercise the pure Python
codec in both the test runner and the MCP subprocess.

See [account tools and event types](docs/account.md) and
[the pinned Photon schema](docs/protocol.md).

## License

Photon MCP is available under the [MIT License](LICENSE). The bundled
protocol descriptors retain their [upstream notices](docs/protocol.md).

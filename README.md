# pi-mcp

`pi-mcp` is a single-binary Rust Model Context Protocol (MCP) server that exposes the [Pi coding agent](https://github.com/earendil-works/pi-coding-agent) (`@earendil-works/pi-coding-agent` `>= 1.5.2 < 2.0.0`, verified against `1.8.0`) as a long-lived, operator-controlled service over Pi's black-box `pi --mode rpc` JSONL protocol and non-interactive CLI.

The calling agent acts as Pi's administrator: managing sessions, driving RPC turns and extension UI prompts, inspecting bundled Pi documentation, editing Pi's `agentDir` configuration, and upgrading Pi cleanly without linking Pi TypeScript internals. Security isolation belongs at the deployment and authentication boundary (such as `oauth2-mcp-gateway`, bearer tokens, or OS/container permissions).

## Features

- **Four focused MCP tools**:
  - `pi_session`: session lifecycle (`start`, `list`, `close`, `kill`) with optional one-call `prompt` + `waitMs`, human-readable `name` aliases, and pre-spawn CLI flag validation. Aliases must not overlap a retained session ID or its `<sessionId>.<reader>` namespace; other `pi-` names remain valid.
  - `pi_rpc`: stateful RPC control (`prompt`, `steer`, `follow_up`, `abort`, `clear_queue`, `poll`, `ui_respond`, `get_state`, `get_messages`, `set_model`, `compact`, `bash`, `abort_bash`) plus universal `raw_rpc` passthrough for any current or future Pi RPC command.
  - `pi_cli`: non-interactive harness CLI (`install`, `remove`, `update`, `list`, `auth`, `mcp`, `help`, `version`, `list_models`, `docs`) with pre-spawn TUI guards (`config`, `auth login`, `mcp login`).
  - `pi_config`: operator-first `agentDir` file management (`info`, `list`, `read`, `write`, `edit`, `delete`) with strict path confinement to `agentDir`, no heuristic redaction or allowlist filtering, a strict JSON syntax rail (with UTF-8 BOM tolerance and `force: true` override) for `settings.json`, `auth.json`, `models.json`, and `mcp.json`, and optional `expectedSha256` optimistic concurrency.
- **Self-discovery via MCP Resources**: `pi://help`, `pi://version`, `pi://models`, `pi://extensions`, `pi://mcp`, `pi://docs`, and `pi://docs/{name}` (with `pi_cli(action="docs")` as a fallback for clients without MCP Resources support).
- **Prompt and UI waits**: `prompt` and a start's optional prompt share one `waitMs` budget for Pi's acknowledgement and the turn, starting when the request is enqueued. Blocking UI can return before acknowledgement; a zero or elapsed budget can return while acknowledgement is pending, without claiming a disposition. Late rejections remain available through `poll` and `pi.error`. Typed `steer` and `follow_up` also return for pending UI or after a `30000` ms acknowledgement budget.
- **Bounded output with explicit gaps**: per-session `16 MiB` logs and `maxBytes` response limits. A response marks output as incomplete when its reader crosses a recorded gap or falls behind the retained log; gap notices include skipped event counts. Start, close, and kill retain the header marker even when the notice is absent from the response body. A log entry shortened to fit the ring remains marked truncated until its reader commits past it.
- **Flexible transports**:
  - Session-scoped **stdio** (default; terminates spawned Pi child process trees when stdio closes).
  - **Shared local daemon** (`PI_MCP_DAEMON=on`) over a private Unix domain socket or owner-only Windows named pipe so Pi sessions survive client disconnects.
  - **Streamable HTTP** (`pi-mcp daemon run --http <addr>`) serving `/mcp` (bearer-authenticated) and `/healthz`.
- **SEP-3415 MCP Events (`2026-07-28`) with strict `2025-11-25` isolation**: exposes `events/list`, `events/poll`, and `events/stream` for `pi.turn_settled`, `pi.ui_request`, `pi.session_exited`, and `pi.error` on `>= 2026-07-28` sessions, while hiding all `2026-07-28` capability fingerprints and returning `-32601` for Events methods on `<= 2025-11-25` clients. Supports both stateful (`initialize`) and stateless (`server/discover`) lifecycles, plus `PI_MCP_HTTP_STATELESS=true` for legacy HTTP clients without `Mcp-Session-Id`. The event ring retains at most `4096` records / `8 MiB`. An oversized single event is skipped; earlier cursors reset with `truncated: true`, and live streams signal the gap before continuing with later events.
- **Graceful `pi_cli(action="update")` drain and transparent lazy respawn**: full/self updates acquire an exclusive update gate, cancel pending extension UI dialogs, clear queued messages, abort active turns/bash, capture each session's latest `sessionFile`, cleanly terminate child process trees to release binary locks, record in-memory `SuspendedSession` entries, run `pi update`, and transparently respawn suspended sessions on the next `pi_rpc` call.

## Quick start

### Install

Download a pre-built static archive from GitHub Releases, verify it against `SHA256SUMS.txt`, and extract `pi-mcp` (`pi-mcp.exe` on Windows). Release binaries are built statically for Linux (`musl` amd64/arm64), macOS (amd64/arm64), and Windows (`msvc` `+crt-static` amd64/arm64).

To build from source with Rust 1.98 or newer:

```bash
cargo build --release --locked
```

Ensure the Pi CLI (`pi`) is installed and on `PATH`, or point `PI_MCP_BIN` to it.

### CLI usage

```text
usage: pi-mcp [--help | --version]
       pi-mcp daemon start [--http <addr>]
       pi-mcp daemon run [--http <addr>]
       pi-mcp daemon status
       pi-mcp daemon stop
```

### Stdio configuration

Register the binary in your MCP client configuration (default session-scoped stdio mode):

```json
{
  "mcpServers": {
    "pi": {
      "command": "/absolute/path/to/pi-mcp"
    }
  }
}
```

### Shared local daemon

Set `PI_MCP_DAEMON=on` to keep Pi RPC sessions alive across stdio client reconnects within one namespace:

```json
{
  "mcpServers": {
    "pi": {
      "command": "/absolute/path/to/pi-mcp",
      "env": {
        "PI_MCP_DAEMON": "on",
        "PI_MCP_NAMESPACE": "default"
      }
    }
  }
}
```

Manage the background daemon with `pi-mcp daemon start`, `pi-mcp daemon status`, and `pi-mcp daemon stop`. On Unix, startup is exclusive per namespace; after an unexpected exit, a later start can recover the stale socket once the OS releases the daemon ownership lock.

### Streamable HTTP

Set `PI_MCP_HTTP_TOKEN` (one or more whitespace-separated bearer tokens, each at least 16 visible ASCII characters) and run the HTTP daemon:

```bash
export PI_MCP_HTTP_TOKEN="replace-with-a-long-secret-token"
pi-mcp daemon run --http 127.0.0.1:8765
```

Point MCP clients to `http://127.0.0.1:8765/mcp` with `Authorization: Bearer <token>`. `/healthz` provides unauthenticated liveness checks. For non-loopback binds or behind a reverse proxy forwarding a public `Host` header, set `PI_MCP_HTTP_ALLOW_REMOTE=1`.

## Environment variables

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `PI_MCP_BIN` | `PATH` (`pi`) | Explicit path to the `pi` executable or launcher script. |
| `PI_MCP_AGENT_DIR` | `$PI_CODING_AGENT_DIR` or `~/.pi/agent` | Default Pi config directory for `pi_config` and spawned sessions. |
| `PI_MCP_DAEMON` | `off` | Set `on` to share persistent Pi sessions across stdio clients in one namespace. |
| `PI_MCP_NAMESPACE` | binary path | Namespace name for shared local daemon grouping. |
| `PI_MCP_HTTP_TOKEN` | unset | Whitespace-separated bearer tokens (`>= 16` visible ASCII characters) required for `--http`. |
| `PI_MCP_HTTP_ALLOW_REMOTE` | unset | Set `1` for non-loopback `--http` binds or reverse-proxy `Host` headers. |
| `PI_MCP_HTTP_STATELESS` | `false` | Set `true` for legacy `<= 2025-11-25` HTTP clients without `Mcp-Session-Id`. |
| `PI_MCP_UI_TIMEOUT_MS` | `120000` | Maximum auto-cancel deadline (ms) for unanswered blocking `extension_ui_request` dialogs. |
| `PI_MCP_MAX_SESSIONS` | `32` | Maximum concurrent active Pi RPC child processes. |

## Development and testing

Run formatting, lints, and the full offline test suite (unit tests, DAG axiom checks, and mock-Pi integration tests):

```bash
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
python3 scripts/ci/run-tests.py
```

On Windows, invoke `python scripts/ci/run-tests.py`.

The real-Pi Docker suite builds `pi-mcp` from the repository and copies the E2E scripts into the image. It runs `@earendil-works/pi-coding-agent@1.8.0` with a local OpenAI-compatible mock LLM endpoint and the suite's Node MCP client, covering stdio and Streamable HTTP without paid LLM API calls. Build the image and run it in an ephemeral container:

```bash
docker build -f tests/e2e-docker/Dockerfile -t pi-mcp-e2e .
docker run --rm pi-mcp-e2e
```

See [`docs/design.md`](docs/design.md) for the full architecture, FR-DP module boundaries, RPC state machine, and SEP-3415 event contracts.

## License

Licensed under [Apache-2.0](LICENSE).

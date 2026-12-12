# pi-mcp Design and Architecture

`pi-mcp` is a single-binary Rust MCP server that exposes the Pi coding agent (`@earendil-works/pi-coding-agent` `1.10.0`) as a long-lived, agent-operated service over Pi's black-box `pi --mode rpc` JSONL protocol and non-interactive CLI.

## 1. Product Contract, Topology, and Trust Model

### 1.1 First-Principles Role
- **The calling Agent is the Pi administrator.** Pi is built for a human operator who owns its harness (models, API keys, extensions, skills, MCP servers, and Pi upgrades). `pi-mcp` transfers that exact operational ownership to an MCP client agent.
- **No heuristic redaction or allowlist theater.** Pi is not a sandbox. `pi-mcp` does not redact `auth.json`, `models.json`, `settings.json`, or `mcp.json`, and does not block config writes behind artificial allowlists. Security isolation belongs at the deployment and authentication boundary (`oauth2-mcp-gateway`, bearer tokens, container/host isolation, OS user permissions).
- **Decoupled brain/hands topology.** `pi-mcp` ("brain") and `fastexec-mcp` ("hands") may run on different hosts (for example, Pi in a remote sandbox with built-in `bash` disabled, calling `fastexec-mcp` on a development host). `pi-mcp` must remain self-sufficient for administering Pi's own harness even when no `fastexec` server exists on Pi's host.
- **Black-box Pi boundary.** `pi-mcp` never links or imports `@earendil-works/pi-coding-agent` TypeScript internals. All runtime interaction goes through `pi --mode rpc` (stdin/stdout JSONL) and non-interactive `pi` CLI subcommands.

### 1.2 Ecosystem Composition
`pi-mcp` is a single-responsibility building block alongside the four existing Rust projects:

```text
MCP Client / mcpcli
  -> oauth2-mcp-gateway   (OAuth 2.1, DCR, PKCE, stdio/HTTP bridging)
  -> mcp-hookd            (optional: SEP-3415 events -> outbound HTTPS webhooks)
  -> pi-mcp               (this server: Pi RPC sessions, harness admin, docs, SEP-3415 events)
       -> pi --mode rpc   (long-lived child process pool)
       -> pi <subcommand> (short-lived non-interactive harness CLI)
```

### 1.3 Intentional Non-Goals (Ponytail `full` Deletion List)
- **No OAuth 2.1 server**: handled by `oauth2-mcp-gateway`.
- **No outbound webhook delivery**: handled by `mcp-hookd` consuming SEP-3415 events.
- **No general host shell, PTY, arbitrary-path file I/O, codemode, or HTTP file transfer**: handled by `fastexec-mcp`.
- **No multi-agent team chat board or opinionated task-planning orchestrator**: belongs in upper-layer agents/skills, not in the MCP primitive server.
- **No Pi TypeScript SDK coupling**: avoids Node/TS runtime fragility and version skew.
- **No disk spill log files or dual-tier global memory-pool allocator**: Pi already persists durable conversation history in its `sessionFile` JSONL (inspectable via `get_messages`/`get_entries`), and remote agents without `fastexec` cannot read daemon runtime files. Fixed per-session ring buffers plus `PI_MCP_MAX_SESSIONS` and `maxBytes` response caps bound memory directly.
- **No MCP Tasks (`SEP-2663`) in v1**: `shortcut: long-poll waitMs/poll cursors plus SEP-3415 events cover sync, async, and push workflows with mcpcli and mcp-hookd; add SEP-2663 task wrappers only if an MCP host cannot use waitMs/poll or SEP-3415`.

### 1.4 External MCP Compatibility
- Built on upstream `rmcp` (no local fork), Rust edition 2024 (`rust-version = "1.98"`).
- Supports stdio (default session-scoped, or shared daemon with `PI_MCP_DAEMON=on`) and Streamable HTTP (`pi-mcp daemon run --http <addr>`).
- Strict MCP version isolation matching `fastexec-mcp`: supports both stateful (`initialize` / `notifications/initialized`) and stateless (`server/discover` with `MCP-Protocol-Version` header and `params._meta["io.modelcontextprotocol/protocolVersion"]`) lifecycles. Clients negotiating `<= 2025-11-25` see zero `2026-07-28` capability fingerprint and receive `-32601` for Events methods; `PI_MCP_HTTP_STATELESS=true` supports legacy stateless HTTP clients without `Mcp-Session-Id`.

## 2. MIT Axiomatic Design (FR-DP Lower-Triangular Matrix)

Each Functional Requirement (FR) maps to one orthogonal Design Parameter (DP) with a strictly acyclic, lower-triangular dependency graph (`tests/dag_axioms.rs` enforces module DAG acyclicity, zero non-test `#[allow(...)]`, and `rmcp` isolation to `mcp`):

| FR | DP (Module) | Depends On | Responsibility |
| :--- | :--- | :--- | :--- |
| **FR1: Host Runtime & Process Trees** | `runtime` | none | Per-spawn `pi` binary and package-root resolution (preserving `PI_MANAGED_INSTALL_ROOT`), `agentDir` resolution and propagation, cross-platform process-tree spawn/kill/reap. |
| **FR2: Wire-Faithful RPC Engine** | `rpc` | `runtime` | Strict `\n` JSONL framing, monotonic `id` correlation, `get_state` startup handshake, turn/compaction/bash completion state machine, `extension_ui_request` queue/timeout, single-session graceful drain, `raw_rpc` passthrough. |
| **FR3: Self-Discovery & Docs** | `docs` | `runtime` | Cached read-only `pi` inspection (`--help`, `--version`, `--list-models`, `list`, `mcp list`) and confined package `docs/*.md` reader with explicit `invalidate()`. |
| **FR4: Session Registry & Async Delivery** | `session` | `rpc` | Active/exited/suspended session registry (`sessionId`, `name` alias, `SuspendedSession`), per-session bounded `CursorLog` ring buffer + delta deduplication + reader cursors + `waitMs` long-poll, SEP-3415 `EventBus`, exclusive `updating` drain gate, and transparent lazy respawn. |
| **FR5: Harness Admin & Config** | `harness` | `runtime` | Non-interactive `pi_cli` runner (with TUI guard and timeouts) and `agentDir`-confined atomic `pi_config` file operations. |
| **FR6: MCP Frontend & Orchestration** | `mcp` | `session`, `harness`, `docs` | `rmcp` server, tool/resource/event handlers, version gating, and cross-module coordination (e.g., `pi_cli(update)` runs `session.drain_all_under_update_gate()` -> `harness.run_cli("update")` -> `docs.invalidate()`; mutating `pi_cli`/`pi_config` calls invoke `docs.invalidate()`). |

None of `runtime`, `rpc`, `docs`, `session`, or `harness` depend on `rmcp` or MCP wire types.

## 3. Agent Ergonomics and Tool Surface

Design rules for an LLM administrator:
- **Exactly 4 cohesive tools + MCP Resources**: `pi_session`, `pi_rpc`, `pi_cli`, `pi_config`, plus `pi://...` Resources (with `pi_cli(action="docs")` serving clients that lack MCP Resources support).
- **Concise schemas, progressive disclosure**: Tool descriptions stay short (~10–15 lines each), listing core actions, the highest-frequency isolation flags (`--no-extensions`, `--no-mcp`, `--exclude-tools bash`, `--no-builtin-tools`, `--no-session`, `--approve`), reserved flags, and a pointer to `pi://help` and `pi://docs`. Full `pi --help` and `rpc-commands.md` are never duplicated into tool schemas.
- **Direct prose output with structured headers**: Direct MCP calls omit `structuredContent` and return compact, scannable text blocks with a single status header line (handle, state, model, pending `uiRequestId` if any) followed by body text and actionable recovery hints on errors.
- **One-call ergonomics**: `pi_session(action="start")` accepts an optional `prompt` and `waitMs` so simple tasks complete in a single round-trip.

### 3.1 `pi_session` — Session Lifecycle
Actions: `start`, `list`, `close`, `kill`.

- **`start`**:
  - Inputs:
    - `name` (optional string, `^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`): human-readable alias unique among active and suspended sessions; also passed as `--name <name>` to Pi. An alias must not equal an existing retained `sessionId` or begin with that ID followed by `.`; other names beginning with `pi-` remain valid. The server assigns a short opaque `sessionId` (e.g., `pi-a1b2c3`) and avoids the same ambiguity with existing aliases and the requested alias when generating it. Callers may address a session by `sessionId`, `name`, or `<sessionId>.<reader>` handle.
    - `cwd` (optional path; defaults to server launch cwd).
    - `model` (optional string, e.g. `provider/id` or `provider/id:thinking`), `thinking` (optional level).
    - `session` (optional path or Pi session ID), `sessionId` (optional Pi `--session-id`), `fork` (optional path or ID), `noSession` (optional bool, default `false`), `sessionDir` (optional path), `agentDir` (optional path; defaults to server's resolved `agentDir`).
    - `approve` (optional bool): maps to `--approve` (`true`) or `--no-approve` (`false`). Tool description explicitly notes that Pi's headless RPC mode cannot show interactive trust prompts and skips untrusted project `.pi/` files unless `approve: true` or configured in `settings.json`.
    - `args` (optional `string[]`): raw Pi CLI flags passed verbatim before `--mode rpc`.
    - `env` (optional `Record<string, string>`): per-session environment variable overrides.
    - `prompt` (optional string), `images` (optional array of `{data: string, mimeType: string}` base64 images, normalized to Pi's `ImageContent` `{"type":"image","data":...,"mimeType":...}`).
    - `startTimeoutMs` (optional `1000..=120000`, default `30000`, accommodating Pi startup MCP server connections).
    - `waitMs` (optional `0..=240000`, default `30000` when `prompt` is set, `0` otherwise), `maxBytes` (optional `100..=4194304`, default `16384`), `includeThinking` (optional bool, default `false`).
  - **Flag validation (before spawn)**:
    - Rejects protocol-breaking or interactive flags in `args`: `--mode`, `-p`, `--print`, `-r`, `--resume`, `--export`, `--help`, `-h`, `--version`, `-v`, `--list-models`, `--tui-mode`, `--`, and any positional prompt or `@file` argument (checked for both `--flag` and `--flag=...`).
    - Rejects collisions between typed fields (`model`, `thinking`, `session`, `sessionId`, `fork`, `noSession`, `sessionDir`, `agentDir`, `name`, `approve`) and corresponding flags in `args`, and rejects Pi's mutually exclusive session flags (`--fork` with `--session`/`--continue`/`--no-session`; `--session-id` with `--session`/`--continue`).
  - **Handshake**: Spawns `pi --mode rpc --agent-dir <resolvedAgentDir> ...` and waits up to `startTimeoutMs` for an initial `get_state` response. Startup failures (bad model, broken extension, invalid flag) fail immediately with `stderr` tail.
  - Returns: reader handle (`<sessionId>.<reader>`), alias (if any), Pi's internal `sessionId` and `sessionFile`, active model/thinking, state, and (if `prompt` was provided) the turn result, running status, or pending UI. The optional prompt follows the shared acknowledgement/turn wait budget in §3.2 after the startup handshake.
- **`list`**:
  - Filters: `state` (`"active"` | `"suspended"` | `"exited"` | `"all"`, default `"all"`), `limit` (default `50`).
  - Returns one concise line per session: handle, alias, state (`idle`, `running`, `compacting`, `waiting_ui`, `draining`, `suspended`, `exited`), model, cwd, pending `uiRequestId` count, and persisted `sessionFile`.
- **`close`**:
  - On a `suspended` session: removes the suspended entry cleanly without respawning Pi.
  - On an active session: cancels all pending `extension_ui_request` dialogs (`cancelled: true`), sends `clear_queue`, sends `abort` (if streaming/compacting) and `abort_bash` (if bash is active), waits briefly for settle, closes stdin, waits up to `graceMs` (default `5000`) for clean exit, then terminates the process tree if still alive. Returns unseen output and final exit status.
- **`kill`**:
  - On a `suspended` session: removes the suspended entry without respawning Pi.
  - On an active session: immediately terminates the Pi child process tree and returns unseen output.

### 3.2 `pi_rpc` — Stateful RPC Control Surface + Universal Passthrough
To keep the MCP tool schema compact and drift-free, `pi_rpc` exposes **13 core stateful/high-frequency actions** with typed fields plus **`raw_rpc`** for all remaining and future Pi RPC commands (documented live in `pi://docs/rpc-commands.md`).

Every call takes `session` (a `sessionId`, `name` alias, or `<sessionId>.<reader>` handle) and `action`.

For `prompt` and the optional `pi_session(action="start")` prompt, `waitMs` is one total budget starting when the request is synchronously enqueued, covering both Pi's preflight acknowledgement and the subsequent turn. A pending blocking UI request returns `waiting_ui` even before acknowledgement; `waitMs: 0` or an elapsed budget may return `running` while acknowledgement is still pending. No `disposition` is claimed until Pi acknowledges. A rejection received after the call returns is retained in bounded output for `poll` and emits `pi.error`.

- **Prompting & streaming control**:
  - `prompt`: `message`, optional `images` (`[{data, mimeType}]` normalized to `ImageContent`), optional `streamingBehavior` (`"steer"` | `"followUp"`), `waitMs` (`0..=240000`, default `30000`), `maxBytes` (`100..=4194304`, default `16384`), `truncate` (`"head_tail"` | `"head"` | `"tail"`), `includeThinking` (default `false`).
  - `steer`: `message`, optional `images` (injects mid-run steering message). Waits up to `30000` ms for acknowledgement, returning early for pending UI or with acknowledgement-pending status when the budget expires.
  - `follow_up`: `message`, optional `images` (queues follow-up after current turn), with the same bounded acknowledgement/UI wait as `steer`.
  - `abort`: aborts current streaming turn or compaction (does not clear queued messages; use `clear_queue` first to stop queued follow-ups).
  - `clear_queue`: clears queued steering/follow-up messages and returns the discarded items.
  - `poll`: waits up to `waitMs` (`0..=240000`, default `30000`) until the turn/compaction/bash settles, an `extension_ui_request` arrives, the process exits, or `waitMs` elapses. Supports `fromStart` (optional bool, default `false`), `maxBytes`, `truncate`, `includeThinking`.
  - `ui_respond`: answers a pending blocking `extension_ui_request` (`uiRequestId` required; mutually exclusive `value`, `confirmed`, or `cancelled: true`), optionally waiting `waitMs` for subsequent progress.
- **High-frequency runtime controls**:
  - `get_state`: returns current Pi state (model, thinking level, `isStreaming`, `isCompacting`, `sessionId`, `sessionFile`, `messageCount`, `pendingMessageCount`).
  - `get_messages`: returns session messages (bounded by `maxBytes`).
  - `set_model`: `provider`, `modelId`, optional `thinkingLevel` (if provided, follows with `set_thinking_level`).
  - `compact`: optional `customInstructions`, `waitMs` (default `30000`).
  - `bash`: `command`, optional `excludeFromContext` (bool, default `false`), `waitMs` (default `30000`), `maxBytes`.
  - `abort_bash`: aborts an in-flight RPC `bash` execution.
- **Universal forward-compatible passthrough**:
  - `raw_rpc`: `payload` (arbitrary JSON object with `"type"`, e.g. `cycle_model`, `get_available_models`, `set_thinking_level`, `get_entries` with `since`, `get_tree`, `fork`, `clone`, `new_session`, `switch_session`, `get_session_stats`, `export_html`, `get_commands`, `set_session_name`, or any future Pi RPC command).
  - `pi-mcp` assigns a unique `id`, writes one `\n`-terminated JSON line to Pi's stdin, correlates the matching `response`, and returns it verbatim.
  - **State synchronization**: `RpcBridge` updates tracked session state from Pi's authoritative event stream (`agent_start`, `agent_settled`, `compaction_start`, `compaction_end`, `extension_ui_request`). Pi reports the effective thinking level through `thinking_level_changed` when it changes. A successful `cycle_model` response supplies both `model` and `thinkingLevel` when a switch occurs. When `raw_rpc` succeeds for a session-mutating command (`new_session`, `switch_session`, `fork`, `clone`), `RpcBridge` issues a lightweight `get_state` refresh so tracked `sessionFile`, `model`, and `thinkingLevel` stay accurate. `set_session_name` via `raw_rpc` updates Pi's internal `sessionName` only and does not rename the `pi-mcp` alias.

### 3.3 `pi_cli` — Non-Interactive Harness CLI, Docs Fallback, and Graceful Upgrade
Executes the host's `pi` binary directly (independent of any running RPC session) or reads bundled Pi docs.

- **Common optional inputs**: `cwd` (defaults to server launch cwd), `agentDir` (defaults to server's resolved `agentDir`, passed via `--agent-dir` and `PI_CODING_AGENT_DIR`), `env` (`Record<string, string>`), `timeoutMs` (`1000..=300000`, default `60000`; default `180000` for `update` and `install`).
- **Supported actions and argv mapping**:
  - Subcommands: `install`, `remove`, `update`, `list`, `auth`, `mcp` (with optional `args: string[]` passed verbatim after the subcommand, e.g., `action: "auth", args: ["check", "--provider", "openai", "--json"]`, `action: "install", args: ["npm:pi-mcp-adapter"]`, `action: "mcp", args: ["add", "my-srv", "https://..."]`).
  - Flag queries: `help` (`--help`), `version` (`--version`), `list_models` (`--list-models` + optional `args`).
  - Bundled docs reader: `docs` (optional `name`: lists available `docs/*.md` when omitted, or returns the named Markdown file verbatim; same backend as `pi://docs` and `pi://docs/{name}`).
- **TUI guard (pre-spawn rejection)**:
  - Rejects `config`, **all** `auth login` invocations (`pi auth login` always requires an interactive TTY even with `--api-key` or `--no-browser`), and **all** `mcp login` invocations (interactive browser/redirect flow).
  - Returns an actionable hint directing the agent to `pi_config` (`settings.json`, `auth.json`, `mcp.json`) so headless calls never hang.
- **Daemon-coordinated graceful `update`**:
  - **Non-draining fast paths**: If `action: "update"` passes `--help`/`-h` or only `--models` (catalog-only update), no sessions are drained; `pi update ...` runs directly (and invalidates `docs` cache for `--models`).
  - **Full/extension/self update path** (never rejects just because sessions are active):
    1. Acquires an exclusive `updating` gate in `session`: a concurrent `pi_cli(action="update")` receives a clear retryable busy error (preventing double-drain), while concurrent `pi_session(start)` and `pi_rpc` calls wait up to `drainTimeoutMs` (default `10000`) or return a clear retryable busy error if their wait expires—preventing races against dying processes or premature respawn mid-upgrade.
    2. For each active session, runs deterministic RPC drain:
       - Auto-cancels all `pendingUi` dialogs (`{"type":"extension_ui_response","id":...,"cancelled":true}`).
       - Sends `clear_queue` (recording any discarded queued message count).
       - If `gate == true` (prompt accepted, `agent_start` not yet observed), waits up to `1000ms` for `agent_start` before aborting (avoiding Pi's pre-`agent_start` abort drop).
       - Sends `abort` (if streaming/compacting) and `abort_bash` (if bash is active).
       - Waits up to `drainTimeoutMs` (default `10000`) for clean settle so Pi flushes its session JSONL.
       - Sends `get_state` to capture the **latest** `sessionFile`.
       - Closes stdin, waits up to `graceMs` (`5000ms`), and terminates any remaining process tree.
    3. For every drained session with a persisted `sessionFile`, records an in-memory `SuspendedSession` (`sessionId`, `name`, `cwd`, `sessionFile`, sanitized `args`, `env`, `agentDir`, `approve`). Sanitized `args` strip all session-selection flags (`--session`, `--session-id`, `--fork`, `-c`, `--continue`) and startup `--model`/`--thinking` overrides so resuming via `--session <latestSessionFile>` neither triggers Pi CLI exclusivity errors nor reverts runtime model changes. Ephemeral `--no-session` sessions are closed and reported as non-resumable.
    4. `SuspendedSession` stays strictly in daemon memory (never written to disk, so per-session `env` API keys are never persisted to plaintext files).
    5. Runs `pi update ...` with all Pi child process file locks released (critical on Windows).
    6. Releases the `updating` gate (even on failure), calls `docs.invalidate()`, and returns the `pi update` exit status/output plus a concise summary of drained/suspended/non-resumable sessions and any discarded queued messages. If `pi update` fails (e.g., network error or Nix-managed Pi), `SuspendedSession` entries remain resumable on the existing binary.
  - **Transparent lazy respawn**: When a subsequent `pi_rpc` call targets a `suspended` session handle or alias, `session` transparently respawns `pi --mode rpc --session <sessionFile>` with the saved sanitized `args`, `cwd`, `env`, and `agentDir` on the freshly resolved `pi` binary, preserves the handle and alias, notes `resumed after update` in the status line, and executes the RPC command.

### 3.4 `pi_config` — Full `agentDir` Configuration Management
Operates directly on Pi's resolved configuration directory (`agentDir`: `PI_MCP_AGENT_DIR` > `PI_CODING_AGENT_DIR` > `~/.pi/agent`). Works even when Pi cannot boot.
- **Actions**: `info`, `list`, `read`, `write`, `edit`, `delete`.
  - `info`: returns resolved `agentDir`, `sessionDir`, resolved `pi` launch path, detected Pi version, and daemon mode/status.
  - `list`: lists files/directories under `agentDir` (optional relative `path`, `depth` default `2`, `maxEntries` default `200`). A zero `depth` or `maxEntries` returns no entries and does not mean the directory is empty; the response still displays `truncated` when set.
  - `read`: bounded UTF-8 text read (`path` relative to `agentDir`, 1-based `offset`, `limit`, capped at 2000 lines / 50 KiB), returning the file's `sha256` digest in the header for optional optimistic concurrency.
  - `write`: creates parent directories as needed and atomically replaces the target file (private sibling temp file + `fsync` + atomic rename, with short bounded retry/backoff on Windows transient `ERROR_ACCESS_DENIED` / sharing violations when Node briefly holds a read handle; refuses non-regular files and multi-hard-link targets). This service instance serializes `write`, `edit`, and `delete` with one mutation lock. Optional `expectedSha256` is checked against the current contents under that lock before atomic replacement, preventing lost updates between concurrent calls to this service. External Pi processes and editors do not share the lock: the digest checks stale contents, but does not provide cross-process atomic compare-and-swap against their writes.
  - `edit`: batch exact-match text replacement evaluated against the original file. Each old text must occur exactly once, counting overlapping occurrences; all hunks are validated before atomic write, and all mismatches are reported without partial edits.
  - `delete`: removes a regular file or empty directory inside `agentDir`.
- **Confinement (trust boundary, not redaction)**: Every path is resolved strictly relative to an anchored `agentDir` handle; `..` traversal and symlinks/reparse points resolving outside `agentDir` are refused. Inside `agentDir`, **all files are readable and writable without redaction or allowlist filtering** (`settings.json`, `auth.json`, `models.json`, `mcp.json`, `extensions/`, `skills/`, `prompts/`, `themes/`).
- **Strict JSON safety rail**: Writing or editing Pi's four top-level JSON config files (`settings.json`, `auth.json`, `models.json`, `mcp.json`) validates strict JSON syntax (tolerating a leading UTF-8 BOM, matching Pi's `JSON.parse(stripBom(...))`) and rejects malformed JSON before replacing the file unless `force: true` is passed.

### 3.5 Self-Discovery: MCP Resources
- **Static Resources**:
  - `pi://help` (`text/plain`): `pi --help` (10s timeout)
  - `pi://version` (`text/plain`): `pi --version` (10s timeout)
  - `pi://models` (`text/plain`): `pi --list-models` (15s timeout)
  - `pi://extensions` (`text/plain`): `pi list` (10s timeout)
  - `pi://mcp` (`text/plain`): `pi mcp list` (15s timeout; non-zero exit when a configured MCP server is disconnected still returns stdout/stderr annotated with the exit code rather than failing `resources/read`)
  - `pi://docs` (`text/plain`): newline-separated index of bundled official Markdown files in Pi's installed package `docs/` directory
- **Resource Template**:
  - `pi://docs/{name}` (`text/markdown`): verbatim official Pi documentation (e.g., `cli.md`, `rpc-commands.md`, `models-configuration.md`, `settings.md`, `mcp.md`, `extensions.md`), confined to the package `docs/` directory without symlink escape. Unknown names return JSON-RPC `-32002` (Resource not found) for `<= 2025-11-25` peers and `-32602` (Invalid params) for `>= 2026-07-28` peers.
- **Caching & invalidation**: `pi://version` uses a 5s TTL and `pi://mcp` / `pi://extensions` / `pi://models` use a 60s TTL, scoped by resolved Pi path and `agentDir`. Help is keyed by resolved Pi path and detected version. The docs index and files are keyed by canonical package docs root and the installed `package.json` version, so an in-place package upgrade changes the cache identity; when that version is unavailable, docs reads bypass persistent caching. `mcp` calls `docs.invalidate()` immediately after any mutating `pi_cli` action (`install`, `remove`, `update`, `mcp`, `auth`) or `pi_config` write/edit/delete. Invalidation advances a generation: an inspection already in progress may return its captured result, but cannot repopulate the invalidated cache.

## 4. RPC Wire Protocol, Completion, and UI Deadlock Prevention

### 4.1 Strict JSONL Framing and Correlation
- `RpcBridge` splits Pi stdout strictly on `0x0A` (`\n`), strips a single trailing `0x0D` (`\r`), ignores blank lines, and never splits on Unicode line separators (`U+2028`/`U+2029`).
- Business RPC commands use `rpc-<seq>` IDs and internal settle probes use `probe-<seq>` IDs, both allocated from one shared monotonic counter. Responses correlate strictly by `id`, never by arrival order.
- A single per-session `stdin` writer task serializes all outbound writes so concurrent `steer`/`abort`/`get_state`/`ui_respond` calls never interleave partial JSON lines.
- Non-JSON stdout lines and `stderr` are captured in a bounded `4 KiB` diagnostic tail surfaced on startup failure or unexpected exit.

### 4.2 Turn, Compaction, and Bash Completion State Machine
Verified against Pi `1.10.0` (`docs/rpc.md`, `docs/rpc-commands.md`) and `pi-subagent-rpc-extension/src/rpc.ts`:
1. **`prompt` dispositions**:
   - `success: false`: returns a tool error with Pi's error message while the call awaits acknowledgement. If the call has already returned for UI or its wait budget, the rejection remains available in bounded output through `poll` and emits `pi.error`.
   - `data.disposition == "handled"`: extension/input handler consumed the prompt without starting a run; return immediately with any captured output/notices (never wait for `agent_settled`).
   - `data.disposition == "queued"`: the message is queued for the current or a later run; Pi may also queue while idle. Waiting stops on settle, pending UI, or expiry of the remaining shared `waitMs` budget.
   - `data.disposition == "started"`: set `gate = true` (acknowledgement is not completion).
2. **Run lifecycle events**:
   - `agent_start` sets `busy = true, gate = false`. `compaction_start` sets `compacting = true`.
   - `message_end` (where `message.role == "assistant"`) records `lastStop = message.stopReason` and `lastError` when `stopReason == "error"`.
   - `agent_settled` clears `busy = false, gate = false` and records `aborted = event.aborted`. `compaction_end` clears `compacting = false`.
3. **Authoritative settle probe**:
   - After a real command response or run/compaction event, `RpcBridge` can send a `get_state` settle probe when `!busy && !compacting && !gate && !probeInFlight`. A probe's own response never schedules another probe; a non-settled result waits for a later business response or event before reconsidering.
   - On the matching probe response, `RpcBridge` re-verifies `!busy && !compacting && !gate && !data.isStreaming && !data.isCompacting && data.pendingMessageCount == 0` (rejecting stale probes if a new prompt started while the probe was in flight) before transitioning to `idle`, waking `prompt`/`poll` waiters, and emitting `pi.turn_settled`.
4. **`compact` and `bash` async `waitMs` semantics**:
   - Pi's `compact` and `bash` RPC commands send their `response` only when the operation finishes (while `bash` streams `bash_execution_update` events into `CursorLog`).
   - If the `response` arrives within `waitMs`, `pi_rpc` returns the completed result directly. If `waitMs` elapses first, `pi_rpc` returns status `compacting` or `running_bash` with unseen streamed output and the reader handle; the caller continues with `poll`, `abort`, or `abort_bash`. Compaction completion details and failures are retained in `CursorLog`, so they remain visible to a later `poll` when the initial wait expires. Remote callers read retained `bash_execution_update` output through `poll` within the buffer and response limits, without needing access to Pi's local `/tmp/...` `fullOutputPath`. Dropped queued events are reported as output gaps (§5.1).

### 4.3 `extension_ui_request` Handling (Agent-Controlled, Deadlock-Free)
- **Blocking dialog requests** (`select`, `confirm`, `input`, `editor`):
  - Enqueued in `pendingUi` with `id`, `method`, `title`, `message`, `options`, `placeholder`, `prefill`, and deadline `now + min(request.timeout, PI_MCP_UI_TIMEOUT_MS)` (or `PI_MCP_UI_TIMEOUT_MS`, default `120_000` ms, when `request.timeout` is absent).
  - Session state surfaces as `waiting_ui`, immediately wakes any active `prompt`/`poll` waiter, and emits a `pi.ui_request` SEP-3415 event.
  - **Atomic ownership**: Both `ui_respond` and the deadline timer compete via `pendingUi.remove(id)`. Only the winner writes `{"type":"extension_ui_response","id":...}` to Pi's stdin. A losing `ui_respond` returns an explicit `ui_request_expired_or_answered` error rather than writing a duplicate response or reporting false success.
  - Any remaining `pendingUi` entries are pruned if the turn settles or the session closes/exits.
- **Fire-and-forget UI events** (`notify`, `setStatus`, `setWidget`, `setTitle`, `set_editor_text`): appended to `CursorLog` without blocking.

## 5. Async Delivery, Cursor Semantics, and SEP-3415 Events

### 5.1 Reader Cursors, Deduplication, and Bounded Memory
- **Ergonomic default cursors (no replay-from-0 trap)**:
  - Each `(mcp_session, pi_session)` maintains a default cursor automatically when addressed by bare `sessionId` or `name` alias. Calling `pi_rpc(action="prompt")` captures a local prompt boundary and reads new output from that turn without first advancing the shared reader. Calling `pi_rpc(action="poll")` advances from the previous cursor position (pass `fromStart: true` explicitly to replay from the ring buffer's oldest retained entry). Cursor commits are monotonic, so a concurrent poll's progress is never rolled back.
  - Calls addressed by bare `sessionId` or alias return the bare `sessionId` as their continuation handle, so following the returned handle keeps the same default cursor. Explicit `<sessionId>.<reader>` handles remain supported for independent multi-reader consumers and return that same explicit handle.
  - Default cursor records are released when their MCP client session ends. Explicit readers remain available across client connections for the lifetime of the retained Pi session.
  - Non-streaming RPC actions (`get_state`, `get_messages`, `set_model`, `abort`, `clear_queue`, `ui_respond`, `abort_bash`, `raw_rpc`) never allocate or advance a reader cursor.
- **Event rendering and delta deduplication**:
  - `CursorLog` appends streaming `text_delta` and `thinking_delta` chunks to the bounded ring and tracks their Unicode character counts for the current assistant message. If `poll`/`prompt` returns while a turn is still running, unseen delta text is delivered; when `message_end` arrives, only the suffix beyond those counts is appended. A bounded text preview supports turn-settled events without retaining a second full copy of the active message. Tool-call details are summarized from `tool_execution_start` / `tool_execution_end`.
  - Thinking/reasoning deltas are omitted by default (`includeThinking: false`) so reasoning tokens do not exhaust the `16 KiB` default `maxBytes` budget. Tool calls and results render as concise summaries; `bash_execution_update` streams render incrementally.
- **Bounded memory & admission-first commit**:
  - Each session retains a fixed-cap `16 MiB` in-memory ring buffer (overwriting oldest entries in O(1)); response bodies fit `maxBytes` (`100..=4194304`, default `16384`) with `head_tail` (default), `head`, or `tail` truncation. If a single log entry is shortened to fit the ring cap, its `truncated` flag remains visible until the reader commits past that entry.
  - The RPC-to-session event queue is also bounded. An overrun records a bounded output-gap notice with the skipped event count. A reader crossing a retained gap receives an output-incomplete header marker even if `maxBytes` truncates the notice from the body; this also applies to `start`, `close`, and `kill` responses. Committing that reader's cursor consumes the gap marker for subsequent polls. Ring eviction continues to signal when a reader has fallen behind the oldest retained entry.
  - The registry retains at most `max(64, PI_MCP_MAX_SESSIONS)` active, suspended, or exited sessions. A new start makes space by evicting the oldest exited session in creation order. Active and suspended sessions are never silently evicted; when no exited entry can free a slot, start asks the caller to close unused suspended sessions. The active-process limit is independent and reserves a slot through spawn and respawn handshakes. Updating or resuming retained sessions does not consume an additional registry slot.
  - **Admission-first invariant**: Reader cursors advance only after the response payload is formatted and ready to deliver. Prompt errors and cancelled waits do not advance the reader; capturing a local prompt boundary alone never commits it.

### 5.2 SEP-3415 MCP Events (`2026-07-28`)
Exposed strictly on `>= 2026-07-28` MCP sessions (hidden from `<= 2025-11-25` clients, which receive `-32601`), matching `fastexec-mcp`, `mcpcli`, and `oauth2-mcp-gateway`:
- **Wire methods & headers**:
  - `events/list`: returns `{resultType: "events/list", events}` with catalog entries carrying `delivery: ["push", "poll"]`, `inputSchema` (optional scalar filters `sessionId` and `name`), and `payloadSchema`. Rejects `Mcp-Name` header on `events/list`.
  - `events/poll`: accepts `{name, arguments?, cursor?, maxAgeMs?, maxEvents?}` (cap `64`), validates the `Mcp-Name` HTTP header (including `=?base64?...?=` decoding; mismatch returns `-32020`), and returns `{resultType: "events/poll", events, cursor, truncated, hasMore, nextPollMs}`.
  - `events/stream`: requires `Accept: text/event-stream` on HTTP (returning HTTP `406` / JSON-RPC `-32600` when absent), validates `Mcp-Name` header (including `=?base64?...?=` decoding; mismatch returns `-32020`), supports `heartbeatMs` (`5000..=30000`, default `30000`), and emits SEP-3415 notifications (`notifications/events/active`, `notifications/events/event`, `notifications/events/heartbeat`, `notifications/events/error`, `notifications/events/terminated`) carrying `params._meta["io.modelcontextprotocol/subscriptionId"]`.
  - Standard SEP-3415 error codes: `-32023` (unknown event), `-32024` (forbidden/disallowed arguments), `-32025` (stream/bus resource exhausted).
- **Event catalog**:
  - `pi.turn_settled`: `{sessionId, name, status, stopReason, error, lastAssistantPreview, sessionFile}`
  - `pi.ui_request`: `{sessionId, name, uiRequestId, method, title, message, options, expiresAt}`
  - `pi.session_exited`: `{sessionId, name, exitCode, signal, reason, sessionFile}`
  - `pi.error`: `{sessionId, name, kind, message}`
- The event ring retains at most `4096` events and `8 MiB`, with at most `64` active streams. A single event larger than the byte budget is skipped without clearing retained history; its global cursor sequence still advances. Existing poll or reconnect cursors preceding that gap reset to the current cursor with `truncated: true`. A fresh request without a cursor starts at the current position.
- Live streams report a skipped event with `notifications/events/active` and `truncated: true`, then continue with subsequent events. Broadcast lag also resets the stream to the current cursor with `truncated: true`, including when the gap notice itself was overwritten. Cursors are global, so this reset conservatively applies across event-name and session filters. Outbound webhook delivery is intentionally unimplemented (`mcp-hookd` sits upstream).

## 6. Daemon, HTTP, Process Trees, and Configuration

### 6.1 Runtime Modes
1. **Default stdio**: `pi-mcp` serves MCP over stdio; all spawned Pi child processes terminate cleanly when stdio closes.
2. **Shared local daemon (`PI_MCP_DAEMON=on`)**: Clients sharing a namespace (`sha256(exe) + PI_MCP_NAMESPACE`) connect over Unix domain socket (`0700` runtime dir) or owner-only Windows named pipe. Pi sessions survive client disconnects. Managed via `pi-mcp daemon start | status | stop | run`. On Unix, an OS-held namespace lock permits one daemon owner at a time and is released on process exit, allowing a later start to reclaim a stale socket after a crash.
3. **Streamable HTTP (`pi-mcp daemon run --http <addr>`)**:
   - Serves `/mcp` and `/healthz` (unauthenticated liveness).
   - Requires `PI_MCP_HTTP_TOKEN` (whitespace-separated bearer tokens, each `>= 16` visible ASCII bytes).
   - Non-loopback binds or reverse-proxy `Host` headers require `PI_MCP_HTTP_ALLOW_REMOTE=1`.
   - `PI_MCP_HTTP_STATELESS=true` enables legacy `<= 2025-11-25` HTTP clients without `Mcp-Session-Id`.
   - Never idle-exits; `SIGINT`/`SIGTERM` drains HTTP listeners and cleanly shuts down all Pi child process trees.

### 6.2 Binary Resolution, `docs/` Discovery, and Process Trees
- **Per-spawn binary resolution (upgrade-safe)**: `runtime` resolves `pi` fresh on every spawn (never caching a versioned `releases/<ver>` path across `pi_cli update`).
  - Checks `PI_MCP_BIN` first, then `PATH`.
  - On managed installs (`<agentDir>/bin/pi-launcher.js` referenced by `pi`, `pi.cmd`, or `pi.ps1`), executes `node <agentDir>/bin/pi-launcher.js` directly (never through `cmd.exe`, avoiding quoting injection) so `pi-launcher.js` reads `<agentDir>/install/current-version` and sets `PI_MANAGED_INSTALL_ROOT` automatically.
  - Every spawned `pi` process receives `--agent-dir <resolvedAgentDir>` and `PI_CODING_AGENT_DIR=<resolvedAgentDir>` so `pi_config` and `pi` never diverge.
- **`docs/` directory discovery**: Resolves `<agentDir>/install/releases/<current-version>/node_modules/@earendil-works/pi-coding-agent/docs` when a managed install exists, otherwise resolves symlinks on the located `pi` executable to its `@earendil-works/pi-coding-agent/docs` package directory.
- **Process-tree ownership**:
  - **Windows**: Every `pi` child (including `pi-launcher.js`'s `node` grandchild) runs inside a Windows Job Object with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` and breakaway disabled.
  - **Linux / macOS**: Spawns each `pi` child in its own process group (`setpgid`) with `SIGTERM` -> grace -> `SIGKILL` targeting the entire process group (covering `pi-launcher.js`'s grandchild), plus `pidfd` reaping on Linux `5.3+`.

### 6.3 Environment Variables
| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `PI_MCP_BIN` | `PATH` (`pi`) | Explicit path to the `pi` executable or launcher script. |
| `PI_MCP_AGENT_DIR` | `$PI_CODING_AGENT_DIR` or `~/.pi/agent` | Default Pi config directory for `pi_config` and spawned sessions. |
| `PI_MCP_DAEMON` | `off` | Set `on` to share persistent Pi sessions across stdio clients in one namespace. |
| `PI_MCP_NAMESPACE` | binary path | Namespace name for shared local daemon grouping. |
| `PI_MCP_HTTP_TOKEN` | unset | Whitespace-separated bearer tokens (`>= 16` visible ASCII) for `--http`. |
| `PI_MCP_HTTP_ALLOW_REMOTE` | unset | Set `1` for non-loopback `--http` binds or reverse-proxy `Host` headers. |
| `PI_MCP_HTTP_STATELESS` | `false` | Set `true` for legacy `<= 2025-11-25` HTTP clients without `Mcp-Session-Id`. |
| `PI_MCP_UI_TIMEOUT_MS` | `120000` | Maximum auto-cancel deadline for unanswered blocking `extension_ui_request` dialogs. |
| `PI_MCP_MAX_SESSIONS` | `32` | Maximum concurrent active Pi RPC child processes. |

## 7. Verification and Testing Strategy

All verification runs offline-safe with zero paid LLM API calls:
1. **Static & Axiom Gates**:
   - `cargo fmt --all -- --check` and `cargo clippy --locked --all-targets -- -D warnings`.
   - `tests/dag_axioms.rs`: verifies acyclic FR-DP module DAG (`runtime -> rpc/docs/harness -> session -> mcp`), zero non-test `#[allow(...)]`, and `rmcp` isolation to `mcp`.
   - `scripts/ci/test_run_tests.py` verifies per-target process cleanup before the Rust suite. Unix targets inherit a unique ownership marker so cleanup includes separate process groups, detached daemons, and reparented descendants; Windows targets enter a kill-on-close Job before execution. Cleanup is bounded and must confirm no live owned descendants before the next target; an inspection or cleanup failure stops the runner.
2. **Unit Tests**:
   - Strict `\n` JSONL framing (split UTF-8 chunks, `\r\n`, `U+2028`/`U+2029`, malformed lines).
   - Reserved/conflicting CLI flag rejection (`--mode`, `-p`, `-r`, `--resume`, `@file`, `--fork`+`--session`).
   - `agentDir` confinement (rejecting `..` and symlink/reparse escapes; allowing all files inside `agentDir` including `auth.json`; strict JSON rail + BOM tolerance + `force: true` override; `expectedSha256` optimistic concurrency).
   - Completion state machine (`started`/`handled`/`queued`, stale `get_state` probe rejection, `compact`/`bash` `waitMs`), `extension_ui_request` `min(request.timeout, PI_MCP_UI_TIMEOUT_MS)` + atomic race ownership, delta-vs-`message_end` deduplication, default cursor vs `fromStart` behavior, admission-first cursor commit.
3. **Mock-Pi Integration Tests**:
   - Deterministic fake `pi` harness testing `pi_session`, all `pi_rpc` actions including `raw_rpc` state sync and `bash`/`abort_bash`, `pi_cli` TUI guards and `update` graceful drain (`waiting_ui` + queued messages + active bash + `gate` window + failed update recovery + stripped-flag lazy respawn), daemon disconnect survival, HTTP bearer auth, `server/discover`, `2025-11-25` vs `2026-07-28` isolation, and SEP-3415 `events/list|poll|stream`.
4. **Real-Pi Docker E2E**:
   - Ephemeral `docker run --rm` container using an image built from `tests/e2e-docker/Dockerfile` (source compiled in the builder stage and E2E scripts copied into the runtime image) running real `@earendil-works/pi-coding-agent` `1.10.0` against a local mock OpenAI-compatible HTTP LLM server (same pattern as `pi-subagent-rpc-extension/test/fake-llm.mjs`), exercising `pi-mcp` over stdio and Streamable HTTP with the suite's Node MCP client, including lifecycle, RPC, resources, configuration, protocol-version isolation, and SEP-3415 polling.

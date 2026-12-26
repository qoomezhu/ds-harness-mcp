# ds-harness-mcp

Connect an MCP client to [DeepSeek Harness](https://github.com/deepseek-ai/deepseek-harness)
through its ACP profile. Run **Streamable HTTP** for a remote client such as
[Kelivo](https://github.com/Chevey339/kelivo), or **stdio** for a local MCP host.
Both transports expose `dsh_ping` and `dsh_prompt(task, cwd?)`. Follow-up prompts
in one session retain conversation history.

```
MCP client (Kelivo / any MCP host)          Local MCP host (spawns child)
        │  HTTPS + Bearer                          │  MCP stdio (newline JSON-RPC)
        ▼                                          ▼
   nginx (TLS, public)                    gateway.py --stdio  (no token needed)
        │  proxy_pass loopback                     │
        ▼                                          │
┌──────────────────────────┐                       │
│  gateway.py  (this repo) │◀──────────────────────┘
│  Streamable HTTP + SSE   │   stdio JSON-RPC
│  or MCP stdio            │ ─────────────────▶ ┌──────────────────────────┐
└──────────────────────────┘                    │  DeepSeek Harness ACP    │
                                                │  dsh --profile acp       │
                                                │  ACP v1                  │
                                                └──────────────────────────┘
```

## DSH compatibility

Tested with the published `@deepseek-ai/dsh` packages **0.3.0-rc.5** and
**0.4.0-alpha.2** on Node.js 24. Both speak ACP v1. See [Tests](#tests) for
the two-turn checks against each CLI using a local model fixture.

| MCP | ACP |
|---|---|
| `initialize`, `tools/list` | Local negotiation and schema; no model request |
| `dsh_ping` | Start or reuse a worker; report live worker count |
| `dsh_prompt` | `session/new` on first turn, then `session/prompt` and `session/update` |
| `MCP-Session-Id` (HTTP) / connection (stdio) | One `sessionId` for subsequent turns |
| DELETE / idle expiry (HTTP) or EOF (stdio) | `session/close` when advertised by DSH |

- **Launch**: the official ACP entry point is the `acp` profile —
  `dsh --profile acp` (see `packages/bundle/acp-app/README.md` and
  `packages/acp/acp/README.md`). Override with `DSH_ACP_COMMAND`. The old
  example script (`node …/acp-demo/lib/bin.js -c cordis.yml`) is still
  used **only** when `DSH_ACP_ENTRY` is set explicitly.
- **Handshake**: `initialize` sends `protocolVersion: 1` (ACP v1; the harness SDK
  exports `PROTOCOL_VERSION = 1`) and `clientCapabilities: {}`.
- **Sessions**: `session/new` sends an absolute `cwd` and `mcpServers: []`.
- **Prompts**: `session/prompt` sends `[{type:"text", text: task}]`; assistant
  text arrives as `session/update` → `agent_message_chunk` notifications.
- **Cancel is a notification**: the harness registers `session/cancel` with
  `onNotification`, so the gateway sends a JSON-RPC notification with no `id`
  and params `{"sessionId": …}` only. Sending it as a request would yield
  `-32601 Method not found` (and previously caused the worker to be killed on
  every timeout).
- **Permissions**: the gateway answers `session/request_permission` with
  `cancelled`. It cannot obtain interactive approval. Set the DSH permission
  policy separately; restricting `cwd` does not sandbox the child process.
- **Completion**: a cancelled turn, token limit, or missing assistant reply
  produces a tool error, not a successful response.

## Features

- **Two-tool MCP surface**: `dsh_ping` (health + live worker count) and `dsh_prompt(task, cwd?)`
- **Two MCP transports**:
  - **Streamable HTTP** — POST for requests, GET for the notification channel,
    DELETE to tear down a session; Bearer auth required
  - **stdio** — `gateway.py --stdio` (or `MCP_TRANSPORT=stdio`): newline-delimited
    JSON-RPC on stdin/stdout for MCP hosts that spawn servers as child
    processes; no Bearer token required, logs go to stderr, stdout is protocol-only
- **Worker pool** — turns on a worker are serialized. Sessions reuse their
  worker while it is alive; switching workers starts a new conversation.
- **HTTP** — requires a Bearer token and expires idle sessions. Expose only
  to trusted clients over TLS.
- **Workspace** — the resolved `cwd` must be under `DSH_WORKSPACE_ROOT` and
  cannot change mid-session.
- **Limits** — configurable request, task and response sizes. When a turn
  times out, the gateway sends a best-effort `session/cancel` notification.

## Requirements

- Python 3.10+ (standard library only).
- A `dsh` CLI that supports `dsh --profile acp`. For example, with Node 24
  and npm: `npm install -g @deepseek-ai/dsh@0.3.0-rc.5`.
- Configure a provider for your DSH profile. For the default DeepSeek provider,
  supply `DEEPSEEK_API_KEY` to the gateway process. A custom base URL must
  support the profile's API (Messages for the tested default, not just OpenAI
  Chat Completions). Never put real keys in a checked-in client config.

## Configuration

CLI flags `--stdio`, `--http` or `--transport {http,stdio}` take priority over
`MCP_TRANSPORT`. `$ROOT` below means the resolved `DSH_WORKSPACE_ROOT`.

| Variable | Default | Purpose |
|---|---|---|
| `KELIVO_MCP_TOKEN` | — | Bearer token clients must present (required in HTTP mode; unused by stdio) |
| `MCP_TRANSPORT` | `http` | `http` or `stdio`; `--stdio` / `--http` CLI flags override it |
| `LISTEN_HOST` | `127.0.0.1` | Bind address — keep loopback, put nginx in front |
| `LISTEN_PORT` | `18790` | Loopback listen port |
| `MCP_PATH` | `/mcp` | JSON-RPC endpoint path |
| `DSH_WORKSPACE_ROOT` | `/srv/agent` (HTTP), `~/.local/share/ds-harness-mcp` (stdio) | Only the stdio default root is created automatically; explicit roots must exist |
| `DSH_DEFAULT_WORKSPACE` | `$ROOT/workspaces/default` | Workspace when `cwd` omitted |
| `DSH_ACP_COMMAND` | — | Explicit ACP child command (shell-quoted); when unset the gateway runs `dsh --profile acp` |
| `DSH_BIN` | `dsh` | `dsh` executable used when `DSH_ACP_COMMAND` is unset |
| `DSH_ACP_PROFILE` | `acp` | Profile passed as `--profile` |
| `DSH_ACP_DIR` | — | ACP child working directory; when unset the gateway uses `DSH_RUNTIME_ROOT` |
| `DSH_ACP_ENTRY` | — | Legacy ACP entry script; enables `DSH_NODE <entry> -c $DSH_ACP_CONFIG` |
| `DSH_NODE` | `node` | Node executable for the legacy entry only |
| `DSH_BASE_URL` | — | Overrides `DEEPSEEK_BASE_URL` when set; only the legacy entry defaults to `http://127.0.0.1:11434/v1` |
| `DSH_RUNTIME_ROOT` | `$ROOT/.dsh-runtime` | Child HOME and XDG data |
| `DSH_HOME` | `$DSH_RUNTIME_ROOT/home` | DSH profile storage; set explicitly to reuse an existing profile |
| `DSH_ACP_POOL_SIZE` | `2` | Target number of live workers to retain when reaping idle workers |
| `MCP_MAX_REQUEST_BYTES` | `2097152` | Max request body |
| `DSH_MAX_TASK_BYTES` | `524288` | Max task text |
| `DSH_MAX_OUTPUT_BYTES` | `4194304` | Cap on streamed assistant text per turn |
| `DSH_PROMPT_TIMEOUT_SECONDS` | `3600` | Wall clock for one turn before cancel |
| `MCP_SESSION_IDLE_SECONDS` | `86400` | Idle session TTL |
| `LOG_LEVEL` | `INFO` | Logging verbosity (always to stderr in stdio mode) |

## Install

### Streamable HTTP (systemd)

The sample unit runs as `ubuntu` and expects a writable `/srv/agent`. Adjust
`User` and `ReadWritePaths` to match your host. Ensure `dsh` and Node.js are
on the service PATH (`DSH_PATH` overrides the inherited PATH for the child).

```bash
sudo install -Dm755 gateway.py /opt/dsh-kelivo-mcp/gateway.py
# Preserve any existing environment file. Add KELIVO_MCP_TOKEN and configure
# the DSH provider here, not in the unit file or in the repository.
sudo touch /etc/default/dsh-kelivo-mcp
sudo chmod 600 /etc/default/dsh-kelivo-mcp
sudoedit /etc/default/dsh-kelivo-mcp
sudo cp dsh-kelivo-mcp.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now dsh-kelivo-mcp
```

### Public HTTPS with nginx

The gateway binds loopback by default. Expose it through nginx:

```nginx
location /dsh-mcp {
    proxy_pass http://127.0.0.1:18790/mcp;
    proxy_http_version 1.1;
    proxy_set_header Authorization $http_authorization;
    proxy_set_header Connection "";
    proxy_read_timeout 3600s;   # long agent turns
    proxy_buffering off;        # SSE heartbeats
}
```

Point clients at `https://your-host/dsh-mcp` with header
`Authorization: Bearer <token>`.

### MCP stdio (local)

For an MCP host that launches servers itself (Claude Desktop / Cursor / IDE
agents / scripts), run the gateway in stdio mode. No listener, no Bearer token;
the host's process boundary is the trust boundary. `stdout` carries only
newline-delimited JSON-RPC; all logs go to `stderr`.

```json
{
  "mcpServers": {
    "deepseek-harness": {
      "command": "python3",
      "args": ["/absolute/path/to/gateway.py", "--stdio"]
    }
  }
}
```

Replace the script path with your local checkout. If the host does not inherit
your shell PATH, set `DSH_PATH` to include both the CLI and Node.js. Choose an
existing `DSH_WORKSPACE_ROOT` to work outside the local default.

To verify discovery without starting DSH:

```bash
printf '%s\n' \
  '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}' \
  '{"jsonrpc":"2.0","id":2,"method":"tools/list"}' \
  | python3 gateway.py --stdio
```

In stdio mode one connection is one MCP session: after `initialize` the gateway
remembers the MCP session id for the rest of the connection, and EOF on stdin
closes the session and stops the ACP children it pinned.

## Client usage (Kelivo, Streamable HTTP)

- MCP type: **Streamable HTTP**
- URL: `https://your-host:8443/dsh-mcp`
- Header: `Authorization: Bearer <KELIVO_MCP_TOKEN>`
- Tools appear as `dsh_ping` / `dsh_prompt`

Raw JSON-RPC works too:

```bash
curl -s https://host/dsh-mcp \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize",
       "params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"curl","version":"0"}}}'
# → 200 + Mcp-Session-Id header; reuse it for tools/call
```

## Tests

Offline unit tests with a fake ACP child (no network, no model):

```bash
python3 -m py_compile gateway.py tests/test_gateway.py
python3 tests/test_gateway.py
```

Covers protocol negotiation, session lifecycle, cwd confinement, turn
serialization, ACP-crash recovery, error surfaces, the latest DSH handshake
(`dsh --profile acp` command resolution, ACP v1 initialize, protocol mismatch),
`session/cancel` as a notification, and MCP stdio framing and teardown.

To run the integration suite, put a real `dsh` on PATH and run:

```bash
dsh --version
python3 tests/smoke_dsh.py
```

This starts a temporary loopback Messages server and a gateway with isolated
HOME, temporary workspaces, and disposable test credentials. The suite checks
both transports, tool discovery, ping, two-turn conversation history, and HTTP
authentication and session deletion. It does not require a paid model call.

## Limitations

- MCP sessions are in memory. After an ACP worker is replaced the next prompt
  starts a fresh context; sessions are not restored from disk.
- Tool-call / reasoning / plan updates from ACP are ignored; only assistant
  text (`agent_message_chunk`) is folded into the final reply. Per-event
  streaming to MCP clients is not implemented.
- No `notifications/tools/list_changed`, resources, prompts or sampling —
  the surface is deliberately two tools.
- Long responses are returned as one text block after the ACP turn completes;
  the SSE channel carries heartbeats only.
- Newer ACP controls (`session/set_config_option` for model / reasoning effort,
  `session/list`, `session/resume`, `session/close`) are not exposed as MCP
  tools yet.
- stdio mode handles one request at a time (sequential loop), like most simple
  stdio MCP servers.

## Similar projects

- [aws-samples/sample-acp-bridge](https://github.com/aws-samples/sample-acp-bridge)
  — exposes CLI agents (Kiro, Claude Code, Codex…) over an HTTP ACP bridge
  with process pools, async jobs and Discord push. Complementary direction
  (ACP-shaped HTTP API, not MCP).
- [openma-ai/deepseek-harness-acp](https://github.com/openma-ai/deepseek-harness-acp)
  — an in-process ACP server for DeepSeek Harness (editor-oriented, stdio).
- [magicbear/agy-acp-bridge](https://github.com/magicbear/agy-acp-bridge) —
  ACP bridge for the Antigravity CLI.

## License

MIT

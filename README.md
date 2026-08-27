# dsh-harness-mcp

An authenticated **Streamable HTTP MCP gateway** for the
[DeepSeek Harness](https://github.com/deepseek-ai) ACP server.

It lets any MCP-only client (chat apps, mobile clients such as
[Kelivo](https://github.com/Chevey339/kelivo), custom tooling) drive a
DeepSeek Harness agent remotely over HTTPS, with multi-turn conversations,
workspace confinement and no secrets in the client.

```
MCP client (Kelivo / any MCP host)
        │  HTTPS + Bearer
        ▼
   nginx (TLS, public)
        │  proxy_pass loopback
        ▼
┌──────────────────────────┐   stdio JSON-RPC   ┌─────────────────────┐
│  gateway.py  (this repo) │ ─────────────────▶ │  DeepSeek Harness   │
│  Streamable HTTP + SSE   │ ◀───────────────── │  ACP server (node)  │
└──────────────────────────┘   session/update   └─────────────────────┘
```

## Why

DeepSeek Harness ships an official **ACP** (Agent Client Protocol) interface —
but editors like Kelivo only speak **MCP**. This gateway translates:

| MCP side | ACP side |
|---|---|
| `initialize` (Streamable HTTP) | one long-lived ACP child process |
| `tools/list` → `dsh_ping`, `dsh_prompt` | `initialize` / `session/new` |
| `tools/call` `dsh_prompt` | `session/prompt` + streamed updates |
| `MCP-Session-Id` | `sessionId` (multi-turn context kept) |
| SSE `GET` channel | heartbeats while ACP streams |

One MCP session maps to one ACP session, so follow-up questions in the same
client conversation continue the same Harness context.

## Features

- **Two-tool MCP surface**: `dsh_ping` (health + live worker count) and `dsh_prompt(task, cwd?)`
- **Worker pool** — each MCP session pins to one ACP child; parallel sessions
  run on separate children (configurable via `DSH_ACP_POOL_SIZE`), idle
  surplus workers are reaped automatically
- **Multi-turn sessions** — MCP session ↔ ACP session mapping with automatic
  re-creation if the ACP child restarts
- **Streamable HTTP + SSE** — POST for requests, GET for the notification
  channel, DELETE to tear down a session
- **Bearer auth** with constant-time comparison; tokens only ever live in an
  env file readable by the service user
- **Workspace confinement** — `cwd` is resolved and must stay under
  `DSH_WORKSPACE_ROOT`; locked after the first turn of a session
- **Size limits** on request bodies (2 MB), task payloads (512 KB) and
  streamed assistant output (`DSH_MAX_OUTPUT_BYTES`, 4 MB default) so a
  runaway reply cannot exhaust gateway memory
- **Turn timeout + cancel** — a turn exceeding `DSH_PROMPT_TIMEOUT_SECONDS`
  receives a best-effort `session/cancel` upstream instead of silently
  burning model quota; a wedged ACP child is recycled
- **Session expiry** — idle MCP sessions are garbage collected
- **Zero third-party dependencies** — Python 3.10+ standard library only
- **Hardened systemd unit** — `ProtectSystem=strict`, `NoNewPrivileges`,
  read-only `/home`, writable paths limited to the sandbox
- **28 offline unit tests** — protocol, session, pool, truncation and cancel
  paths covered without a real ACP child

## Requirements

- Python 3.10+ (uses `pathlib.Path.is_relative_to`, `X | None` unions)
- Node.js with a DeepSeek Harness ACP server (default paths expect the
  `acp-server` example from the harness checkout — override with env vars)
- An OpenAI-compatible model endpoint reachable from the host
  (e.g. [cli-proxy-api](https://github.com/router-for-me/CLIProxyAPI) on
  loopback)

## Configuration

All configuration is via environment variables:

| Variable | Default | Purpose |
|---|---|---|
| `KELIVO_MCP_TOKEN` | — (required) | Bearer token clients must present |
| `LISTEN_HOST` | `127.0.0.1` | Bind address — keep loopback, put nginx in front |
| `LISTEN_PORT` | `18790` | Loopback listen port |
| `MCP_PATH` | `/mcp` | JSON-RPC endpoint path |
| `DSH_WORKSPACE_ROOT` | `/srv/agent` | Root all `cwd` values must stay under |
| `DSH_DEFAULT_WORKSPACE` | `$ROOT/dsh/workspaces/default` | Workspace when `cwd` omitted |
| `DSH_ACP_DIR` | `/opt/deepseek-harness/acp-server` | ACP child working directory |
| `DSH_NODE` | `node` | Node executable |
| `DSH_ACP_ENTRY` | harness `acp-demo/lib/bin.js` | ACP entry script |
| `DSH_BASE_URL` | `http://127.0.0.1:11434/v1` | OpenAI-compatible endpoint for the agent |
| `DSH_RUNTIME_ROOT` | `$ROOT/.dsh-runtime` | HOME/XDG dirs for the ACP child |
| `DSH_ACP_POOL_SIZE` | `2` | ACP child processes kept for parallel sessions |
| `DSH_ACP_POOL_SIZE` | `2` | ACP child processes kept for parallel sessions |
| `MCP_MAX_REQUEST_BYTES` | `2097152` | Max request body |
| `DSH_MAX_TASK_BYTES` | `524288` | Max task text |
| `DSH_MAX_OUTPUT_BYTES` | `4194304` | Cap on streamed assistant text per turn |
| `DSH_PROMPT_TIMEOUT_SECONDS` | `3600` | Wall clock for one turn before cancel |
| `MCP_SESSION_IDLE_SECONDS` | `86400` | Idle session TTL |
| `LOG_LEVEL` | `INFO` | Logging verbosity |

## Install

```bash
sudo install -Dm755 gateway.py /opt/dsh-kelivo-mcp/gateway.py

# Token + env (root-only readable)
sudo install -Dm600 /dev/null /etc/default/dsh-kelivo-mcp
echo 'KELIVO_MCP_TOKEN=<generate-a-long-random-token>' | sudo tee -a /etc/default/dsh-kelivo-mcp

sudo cp dsh-kelivo-mcp.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now dsh-kelivo-mcp
```

### Public HTTPS with nginx

The gateway binds loopback only. Expose it through nginx:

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

## Client usage (Kelivo)

- MCP type: **Streamable HTTP** (or SSE)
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
python3 tests/test_gateway.py
```

Covers protocol negotiation, session lifecycle, cwd confinement, turn
serialization, ACP-crash recovery and error surfaces (22 tests).

## Design notes

- **Turn serialization**: each MCP session holds a `turn_lock`; prompts to one
  ACP session are serialized because the update buffer is per-session.
- **Crash recovery**: the ACP child carries a generation counter; if it was
  restarted, the gateway transparently opens a fresh ACP session instead of
  sending a stale session id (context is lost but the call still succeeds).
- **No secret in the client**: the DeepSeek endpoint URL and any keys stay on
  the server; clients only ever hold the gateway Bearer token.
- **Stderr discipline**: ACP diagnostics are truncated to 500 chars and never
  include task bodies.

## Limitations

- Single ACP child process shared by all MCP sessions (adequate for a
  personal gateway; see `sample-acp-bridge` below for a process-pool design).
- Tool-call / reasoning / plan updates from ACP are folded into the final
  text; per-event streaming to MCP clients is not implemented.
- No `notifications/tools/list_changed`, resources, prompts or sampling —
  the surface is deliberately two tools.
- Long responses are returned as one text block after the ACP turn completes;
  the SSE channel carries heartbeats only.

## Similar projects

- [aws-samples/sample-acp-bridge](https://github.com/aws-samples/sample-acp-bridge)
  — exposes CLI agents (Kiro, Claude Code, Codex…) over an HTTP ACP bridge
  with process pools, async jobs and Discord push. Complementary direction
  (ACP-shaped HTTP API, not MCP).
- [openma-ai/deepseek-harness-acp](https://github.com/openma-ai/deepseek-harness-acp)
  — an in-process ACP server for DeepSeek Harness (editor-oriented, stdio).
- [magicbear/agy-acp-bridge](https://github.com/magicbear/agy-acp-bridge) —
  ACP bridge for the Antigravity CLI.

If you need MCP clients to reach DeepSeek Harness over the network, this is
the piece those projects do not ship.

## License

MIT

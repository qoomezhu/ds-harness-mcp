#!/usr/bin/env python3
"""Authenticated Streamable HTTP MCP gateway for DeepSeek Harness ACP.

The gateway exposes a deliberately small MCP surface for Kelivo:
  - dsh_ping
  - dsh_prompt(task, cwd?)

One MCP session is mapped to one ACP session, so repeated dsh_prompt calls from
one live Kelivo MCP connection continue the same DeepSeek Harness conversation.
The gateway never exposes the DeepSeek API key and only binds to loopback; nginx
provides the public HTTPS endpoint and forwards the Bearer header.
"""
from __future__ import annotations

import dataclasses
import hmac
import http.server
import json
import logging
import os
import pathlib
import queue
import secrets
import signal
import subprocess
import threading
import time
import uuid
from typing import Any


LOG = logging.getLogger("dsh-kelivo-mcp")

LISTEN_HOST = os.environ.get("LISTEN_HOST", "127.0.0.1")
LISTEN_PORT = int(os.environ.get("LISTEN_PORT", "18789"))
MCP_TOKEN = os.environ.get("KELIVO_MCP_TOKEN", "")
MCP_PATH = os.environ.get("MCP_PATH", "/mcp")
WORKSPACE_ROOT = pathlib.Path(
    os.environ.get("DSH_WORKSPACE_ROOT", "/srv/agent")
).resolve()
DEFAULT_WORKSPACE = pathlib.Path(
    os.environ.get("DSH_DEFAULT_WORKSPACE", "/srv/agent/dsh/workspaces/default")
).resolve()
MAX_REQUEST_BYTES = int(os.environ.get("MCP_MAX_REQUEST_BYTES", str(2 * 1024 * 1024)))
MAX_TASK_BYTES = int(os.environ.get("DSH_MAX_TASK_BYTES", str(512 * 1024)))
SESSION_IDLE_SECONDS = int(os.environ.get("MCP_SESSION_IDLE_SECONDS", str(24 * 3600)))
ACP_START_DIR = pathlib.Path(
    os.environ.get("DSH_ACP_DIR", "/srv/agent/deepseek-harness/acp-server")
).resolve()
ACP_NODE = os.environ.get("DSH_NODE", "node")
ACP_ENTRY = os.environ.get(
    "DSH_ACP_ENTRY",
    "/srv/agent/deepseek-harness/packages/examples/acp-demo/lib/bin.js",
)

SUPPORTED_PROTOCOLS = {
    "2024-11-05",
    "2025-03-26",
    "2025-06-18",
    "2025-11-25",
}
SELECTED_PROTOCOL = "2025-03-26"

TOOLS = [
    {
        "name": "dsh_ping",
        "description": "Check the DeepSeek Harness MCP gateway and ACP backend.",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "dsh_prompt",
        "description": (
            "Send a task to DeepSeek Harness. Calls made through the same MCP "
            "session continue the same Harness conversation. The optional cwd "
            "must stay under /srv/agent."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "task": {
                    "type": "string",
                    "description": "The task or follow-up message for DeepSeek Harness.",
                },
                "cwd": {
                    "type": "string",
                    "description": "Workspace path under /srv/agent; fixed after the first turn.",
                    "default": str(DEFAULT_WORKSPACE),
                },
            },
            "required": ["task"],
            "additionalProperties": False,
        },
    },
]


class GatewayError(Exception):
    """A client-visible JSON-RPC or tool error."""


@dataclasses.dataclass
class McpSession:
    session_id: str
    protocol_version: str
    created_at: float = dataclasses.field(default_factory=time.time)
    last_seen: float = dataclasses.field(default_factory=time.time)
    cwd: pathlib.Path | None = None
    acp_session_id: str | None = None
    acp_generation: int | None = None
    turn_lock: threading.Lock = dataclasses.field(default_factory=threading.Lock)
    closed: threading.Event = dataclasses.field(default_factory=threading.Event)

    def touch(self) -> None:
        self.last_seen = time.time()


class AcpClient:
    """Small ACP JSON-RPC client for the local DSH automation server."""

    def __init__(self) -> None:
        self.process: subprocess.Popen[str] | None = None
        self.process_lock = threading.RLock()
        self.write_lock = threading.Lock()
        self.pending: dict[str, queue.Queue[dict[str, Any]]] = {}
        self.pending_lock = threading.Lock()
        self.update_lock = threading.Lock()
        self.update_buffers: dict[str, list[str]] = {}
        self.turn_lock = threading.Lock()
        self.generation = 0
        self.last_error = ""

    def _command(self) -> list[str]:
        return [ACP_NODE, ACP_ENTRY, "-c", "cordis.yml"]

    def _environment(self) -> dict[str, str]:
        env = os.environ.copy()
        env.update(
            {
                "DSH_HOME": "/srv/agent/dsh/home",
                "DSH_WORKSPACE": str(DEFAULT_WORKSPACE),
                "DSH_PERMISSION_MODE": "workspace-write",
                "HOME": "/srv/agent/dsh/runtime-home",
                "XDG_CACHE_HOME": "/srv/agent/dsh/cache",
                "XDG_CONFIG_HOME": "/srv/agent/dsh/config",
                "XDG_STATE_HOME": "/srv/agent/dsh/state",
                "DEEPSEEK_BASE_URL": os.environ.get("DSH_BASE_URL", "http://127.0.0.1:8317/v1"),
                "PATH": "/usr/local/bin:/usr/bin:/bin",
            }
        )
        return env

    def _alive(self) -> bool:
        return self.process is not None and self.process.poll() is None

    def start(self) -> None:
        with self.process_lock:
            if self._alive():
                return
            self.stop()
            if not ACP_START_DIR.is_dir():
                raise GatewayError(f"ACP working directory is missing: {ACP_START_DIR}")
            if not pathlib.Path(ACP_NODE).exists():
                raise GatewayError(f"Node executable is missing: {ACP_NODE}")
            try:
                self.process = subprocess.Popen(
                    self._command(),
                    cwd=str(ACP_START_DIR),
                    env=self._environment(),
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    bufsize=1,
                    start_new_session=True,
                )
            except OSError as exc:
                self.process = None
                raise GatewayError(f"Could not start ACP server: {exc}") from exc
            self.generation += 1
            threading.Thread(target=self._read_stdout, daemon=True, name="dsh-acp-out").start()
            threading.Thread(target=self._read_stderr, daemon=True, name="dsh-acp-err").start()

        # Match the existing ACP deployment contract. This is a protocol
        # handshake only and does not invoke the model.
        try:
            self.rpc(
                "initialize",
                {"protocolVersion": 1, "clientCapabilities": {}},
                timeout=90,
            )
        except Exception:
            # Do not leave a half-initialized child that future calls would
            # mistake for a healthy ACP process.
            self.stop()
            raise
        LOG.info("DeepSeek Harness ACP backend initialized")

    def stop(self) -> None:
        with self.process_lock:
            process = self.process
            self.process = None
            if process is None:
                return
            try:
                if process.stdin:
                    process.stdin.close()
            except OSError:
                pass
            try:
                process.terminate()
                process.wait(timeout=5)
            except (OSError, subprocess.TimeoutExpired):
                try:
                    process.kill()
                except OSError:
                    pass
            with self.pending_lock:
                self.pending.clear()
            with self.update_lock:
                self.update_buffers.clear()

    def ensure_started(self) -> None:
        if not self._alive():
            self.start()

    def _send_raw(self, message: dict[str, Any]) -> None:
        process = self.process
        if process is None or process.stdin is None or not self._alive():
            raise GatewayError("ACP server process is not running")
        encoded = json.dumps(message, ensure_ascii=False, separators=(",", ":"))
        with self.write_lock:
            try:
                process.stdin.write(encoded + "\n")
                process.stdin.flush()
            except (BrokenPipeError, OSError) as exc:
                raise GatewayError(f"ACP stdin failed: {exc}") from exc

    def rpc(
        self,
        method: str,
        params: dict[str, Any],
        *,
        timeout: float,
    ) -> dict[str, Any]:
        request_id = uuid.uuid4().hex
        result_queue: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=1)
        with self.pending_lock:
            self.pending[request_id] = result_queue
        try:
            self._send_raw(
                {
                    "jsonrpc": "2.0",
                    "id": request_id,
                    "method": method,
                    "params": params,
                }
            )
            try:
                response = result_queue.get(timeout=timeout)
            except queue.Empty as exc:
                raise GatewayError(f"ACP timeout: {method}") from exc
            if "error" in response:
                raise GatewayError(f"ACP error {method}: {response['error']}")
            result = response.get("result")
            return result if isinstance(result, dict) else {}
        finally:
            with self.pending_lock:
                self.pending.pop(request_id, None)

    def _read_stdout(self) -> None:
        process = self.process
        if process is None or process.stdout is None:
            return
        try:
            for line in process.stdout:
                line = line.strip()
                if not line:
                    continue
                try:
                    message = json.loads(line)
                except json.JSONDecodeError:
                    LOG.warning("Ignoring non-JSON ACP stdout")
                    continue
                if not isinstance(message, dict):
                    continue
                method = message.get("method")
                if method in {"session/update", "session_update"}:
                    self._handle_update(message)
                    continue
                if method in {"session/request-permission", "session/request_permission"}:
                    self._handle_permission(message)
                    continue
                request_id = str(message.get("id", ""))
                if request_id:
                    with self.pending_lock:
                        result_queue = self.pending.get(request_id)
                    if result_queue is not None:
                        try:
                            result_queue.put_nowait(message)
                        except queue.Full:
                            pass
        finally:
            if self.process is process:
                self.last_error = "ACP stdout closed"
                LOG.error("DeepSeek Harness ACP process stdout closed")

    def _read_stderr(self) -> None:
        process = self.process
        if process is None or process.stderr is None:
            return
        try:
            for line in process.stderr:
                text = line.strip()
                if text:
                    # Do not echo task bodies or environment values. ACP
                    # diagnostics are truncated to keep the gateway journal bounded.
                    LOG.warning("ACP: %s", text[:500])
        except OSError:
            pass

    def _handle_permission(self, message: dict[str, Any]) -> None:
        request_id = message.get("id")
        if request_id is None:
            return
        params = message.get("params")
        options = params.get("options") if isinstance(params, dict) else None
        option_id = "allow-once"
        if isinstance(options, list):
            for option in options:
                if not isinstance(option, dict):
                    continue
                candidate = str(option.get("optionId") or option.get("id") or "")
                lowered = candidate.lower().replace("_", "-")
                if "allow" in lowered and "once" in lowered:
                    option_id = candidate
                    break
        try:
            self._send_raw(
                {
                    "jsonrpc": "2.0",
                    "id": request_id,
                    "result": {
                        "outcome": {
                            "outcome": "selected",
                            "optionId": option_id,
                        }
                    },
                }
            )
        except GatewayError as exc:
            LOG.error("Could not answer ACP permission request: %s", exc)

    def _handle_update(self, message: dict[str, Any]) -> None:
        params = message.get("params")
        if not isinstance(params, dict):
            return
        update = params.get("update")
        if not isinstance(update, dict):
            update = params
        kind = str(update.get("sessionUpdate") or update.get("type") or "")
        if kind not in {"agent_message_chunk", "agent_message"}:
            return
        content = update.get("content")
        if not isinstance(content, dict) or content.get("type") != "text":
            return
        text = content.get("text")
        if not isinstance(text, str) or not text:
            return
        acp_session_id = str(
            params.get("sessionId")
            or params.get("session_id")
            or update.get("sessionId")
            or ""
        )
        with self.update_lock:
            if acp_session_id and acp_session_id in self.update_buffers:
                self.update_buffers[acp_session_id].append(text)
            elif len(self.update_buffers) == 1:
                # Some ACP builds omit sessionId from notifications. There is
                # only one active prompt because gateway turns are serialized.
                next(iter(self.update_buffers.values())).append(text)

    def new_session(self, cwd: pathlib.Path) -> str:
        self.ensure_started()
        result = self.rpc(
            "session/new",
            {"cwd": str(cwd), "mcpServers": []},
            timeout=90,
        )
        session_id = str(result.get("sessionId") or result.get("session_id") or "")
        if not session_id:
            raise GatewayError("ACP session/new returned no session ID")
        return session_id

    def prompt(self, acp_session_id: str, task: str) -> str:
        self.ensure_started()
        with self.update_lock:
            self.update_buffers[acp_session_id] = []
        try:
            self.rpc(
                "session/prompt",
                {
                    "sessionId": acp_session_id,
                    "prompt": [{"type": "text", "text": task}],
                },
                timeout=3600,
            )
            with self.update_lock:
                text = "".join(self.update_buffers.get(acp_session_id, []))
            return text.strip() or "(DeepSeek Harness returned no assistant text)"
        finally:
            with self.update_lock:
                self.update_buffers.pop(acp_session_id, None)


class GatewayState:
    def __init__(self) -> None:
        self.sessions: dict[str, McpSession] = {}
        self.lock = threading.RLock()
        self.acp = AcpClient()

    def new_session(self, protocol_version: str) -> McpSession:
        session = McpSession(
            session_id=secrets.token_hex(24),
            protocol_version=protocol_version,
        )
        with self.lock:
            self.sessions[session.session_id] = session
        return session

    def get_session(self, session_id: str | None) -> McpSession:
        if not session_id:
            raise GatewayError("MCP-Session-Id is required; initialize first")
        with self.lock:
            session = self.sessions.get(session_id)
        if session is None or session.closed.is_set():
            raise GatewayError("Unknown or expired MCP session")
        session.touch()
        return session

    def remove_session(self, session_id: str) -> None:
        with self.lock:
            session = self.sessions.pop(session_id, None)
        if session:
            session.closed.set()

    def cleanup_loop(self, stop_event: threading.Event) -> None:
        while not stop_event.wait(300):
            cutoff = time.time() - SESSION_IDLE_SECONDS
            with self.lock:
                expired = [
                    sid
                    for sid, session in self.sessions.items()
                    if session.last_seen < cutoff
                ]
            for sid in expired:
                LOG.info("Expiring idle MCP session")
                self.remove_session(sid)


STATE = GatewayState()
STOP_EVENT = threading.Event()


def validate_workspace(raw: Any) -> pathlib.Path:
    if raw is None or str(raw).strip() == "":
        candidate = DEFAULT_WORKSPACE
    elif not isinstance(raw, str):
        raise GatewayError("cwd must be a string")
    else:
        candidate = pathlib.Path(os.path.expanduser(raw)).resolve()
    root = WORKSPACE_ROOT
    if candidate != root and root not in candidate.parents:
        raise GatewayError(f"cwd must stay under {root}")
    try:
        candidate.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise GatewayError(f"cwd is not usable: {exc}") from exc
    return candidate


def choose_protocol(requested: Any) -> str:
    requested_text = str(requested or "")
    return requested_text if requested_text in SUPPORTED_PROTOCOLS else SELECTED_PROTOCOL


def jsonrpc_error(request_id: Any, code: int, message: str) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": request_id,
        "error": {"code": code, "message": message},
    }


def tool_text(text: str, *, is_error: bool = False) -> dict[str, Any]:
    result: dict[str, Any] = {
        "content": [{"type": "text", "text": text}],
    }
    if is_error:
        result["isError"] = True
    return result


def handle_rpc(
    payload: dict[str, Any],
    supplied_session_id: str | None,
) -> tuple[dict[str, Any] | None, str | None]:
    method = payload.get("method")
    request_id = payload.get("id")
    params = payload.get("params")
    if not isinstance(params, dict):
        params = {}

    if method == "initialize":
        protocol = choose_protocol(params.get("protocolVersion"))
        if supplied_session_id:
            try:
                session = STATE.get_session(supplied_session_id)
            except GatewayError:
                session = STATE.new_session(protocol)
        else:
            session = STATE.new_session(protocol)
        return (
            {
                "jsonrpc": "2.0",
                "id": request_id,
                "result": {
                    "protocolVersion": protocol,
                    "capabilities": {"tools": {"listChanged": False}},
                    "serverInfo": {
                        "name": "dsh-kelivo-mcp",
                        "version": "1.0.0",
                    },
                },
            },
            session.session_id,
        )

    if method in {"notifications/initialized", "notifications/cancelled"}:
        if supplied_session_id:
            STATE.get_session(supplied_session_id)
        return None, supplied_session_id

    if method == "ping":
        if supplied_session_id:
            STATE.get_session(supplied_session_id)
        return {"jsonrpc": "2.0", "id": request_id, "result": {}}, supplied_session_id

    session = STATE.get_session(supplied_session_id)

    if method == "tools/list":
        return (
            {
                "jsonrpc": "2.0",
                "id": request_id,
                "result": {"tools": TOOLS},
            },
            session.session_id,
        )

    if method != "tools/call":
        return jsonrpc_error(request_id, -32601, f"Method not found: {method}"), session.session_id

    name = params.get("name")
    arguments = params.get("arguments") or {}
    if not isinstance(arguments, dict):
        return jsonrpc_error(request_id, -32602, "tools/call arguments must be an object"), session.session_id

    if name == "dsh_ping":
        try:
            STATE.acp.ensure_started()
            result = tool_text("DeepSeek Harness ACP backend is connected.")
        except Exception as exc:
            LOG.error("dsh_ping failed: %s", exc)
            result = tool_text(f"DeepSeek Harness backend unavailable: {exc}", is_error=True)
        return {
            "jsonrpc": "2.0",
            "id": request_id,
            "result": result,
        }, session.session_id

    if name != "dsh_prompt":
        return {
            "jsonrpc": "2.0",
            "id": request_id,
            "result": tool_text(f"Unknown tool: {name}", is_error=True),
        }, session.session_id

    task = arguments.get("task")
    if not isinstance(task, str) or not task.strip():
        return jsonrpc_error(request_id, -32602, "dsh_prompt requires a non-empty task"), session.session_id
    if len(task.encode("utf-8")) > MAX_TASK_BYTES:
        return jsonrpc_error(request_id, -32602, f"task exceeds {MAX_TASK_BYTES} bytes"), session.session_id

    requested_cwd = validate_workspace(arguments.get("cwd"))
    with session.turn_lock:
        if session.cwd is None:
            session.cwd = requested_cwd
        elif session.cwd != requested_cwd:
            return tool_response(
                request_id,
                tool_text(
                    f"This MCP session is bound to {session.cwd}; start a new Kelivo MCP connection to use {requested_cwd}.",
                    is_error=True,
                ),
                session.session_id,
            )
        try:
            with STATE.acp.turn_lock:
                # If the ACP child was restarted, its in-memory session table
                # is gone. Start a fresh ACP session instead of sending an old
                # session ID into the new process.
                STATE.acp.ensure_started()
                if (
                    session.acp_session_id is None
                    or session.acp_generation != STATE.acp.generation
                ):
                    session.acp_session_id = STATE.acp.new_session(session.cwd)
                    session.acp_generation = STATE.acp.generation
                response = STATE.acp.prompt(session.acp_session_id, task)
            result = tool_text(response)
        except Exception as exc:
            LOG.error("dsh_prompt failed: %s", exc)
            result = tool_text(f"DeepSeek Harness task failed: {exc}", is_error=True)
    return tool_response(request_id, result, session.session_id)


def tool_response(request_id: Any, result: dict[str, Any], session_id: str) -> tuple[dict[str, Any], str]:
    return {
        "jsonrpc": "2.0",
        "id": request_id,
        "result": result,
    }, session_id


class GatewayHTTPServer(http.server.ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


class McpHttpHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "dsh-kelivo-mcp/1.0"

    def log_message(self, fmt: str, *args: Any) -> None:
        # Never log headers; in particular, do not leak the Bearer token.
        LOG.info("HTTP " + fmt, *args)

    def _authorized(self) -> bool:
        supplied = self.headers.get("Authorization", "")
        expected = "Bearer " + MCP_TOKEN
        return bool(MCP_TOKEN) and hmac.compare_digest(supplied, expected)

    def _send_bytes(
        self,
        status: int,
        body: bytes = b"",
        *,
        content_type: str = "application/json",
        session_id: str | None = None,
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        if session_id:
            self.send_header("MCP-Session-Id", session_id)
        for key, value in (extra_headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        if body:
            self.wfile.write(body)
            self.wfile.flush()

    def _send_json(
        self,
        status: int,
        payload: dict[str, Any] | list[Any],
        *,
        session_id: str | None = None,
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self._send_bytes(
            status,
            body,
            content_type="application/json",
            session_id=session_id,
            extra_headers=extra_headers,
        )

    def _unauthorized(self) -> None:
        self.close_connection = True
        self._send_bytes(
            401,
            b'{"error":"unauthorized"}',
            extra_headers={
                "WWW-Authenticate": 'Bearer realm="dsh-kelivo-mcp"',
                "Connection": "close",
            },
        )

    def _read_payload(self) -> dict[str, Any] | list[Any] | None:
        raw_length = self.headers.get("Content-Length")
        if raw_length is None:
            raise GatewayError("Content-Length is required")
        try:
            length = int(raw_length)
        except ValueError as exc:
            raise GatewayError("Invalid Content-Length") from exc
        if length < 0 or length > MAX_REQUEST_BYTES:
            raise GatewayError(f"Request body exceeds {MAX_REQUEST_BYTES} bytes")
        body = self.rfile.read(length)
        if len(body) != length:
            raise GatewayError("Incomplete request body")
        try:
            payload = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise GatewayError("Request body must be UTF-8 JSON") from exc
        if not isinstance(payload, (dict, list)):
            raise GatewayError("Request body must be a JSON object or batch")
        return payload

    def _path_ok(self) -> bool:
        # The public nginx location maps /dsh-mcp to this internal endpoint.
        # Accept a trailing slash for clients that normalize URLs.
        return self.path.split("?", 1)[0].rstrip("/") == MCP_PATH.rstrip("/")

    def do_OPTIONS(self) -> None:
        if not self._authorized():
            self._unauthorized()
            return
        self._send_bytes(
            204,
            b"",
            content_type="text/plain",
            extra_headers={"Allow": "OPTIONS, GET, POST, DELETE"},
        )

    def do_POST(self) -> None:
        if not self._path_ok():
            self._send_json(404, {"error": "not found"})
            return
        if not self._authorized():
            self._unauthorized()
            return
        supplied_session_id = self.headers.get("MCP-Session-Id")
        payload: dict[str, Any] | list[Any] | None = None
        try:
            payload = self._read_payload()
            if isinstance(payload, list):
                responses: list[dict[str, Any]] = []
                response_session_id = supplied_session_id
                for item in payload:
                    if not isinstance(item, dict):
                        responses.append(jsonrpc_error(None, -32600, "Invalid JSON-RPC request"))
                        continue
                    response, response_session_id = handle_rpc(item, response_session_id)
                    if response is not None:
                        responses.append(response)
                if not responses:
                    self._send_bytes(202, b"", content_type="text/plain", session_id=response_session_id)
                else:
                    self._send_json(200, responses, session_id=response_session_id)
                return
            response, response_session_id = handle_rpc(payload, supplied_session_id)
            if response is None:
                self._send_bytes(202, b"", content_type="text/plain", session_id=response_session_id)
            else:
                self._send_json(200, response, session_id=response_session_id)
        except GatewayError as exc:
            request_id = payload.get("id") if isinstance(payload, dict) else None
            self._send_json(400, jsonrpc_error(request_id, -32000, str(exc)))
        except Exception as exc:
            LOG.exception("Unhandled MCP request failure")
            request_id = payload.get("id") if isinstance(payload, dict) else None
            self._send_json(500, jsonrpc_error(request_id, -32603, "Internal gateway error"))

    def do_GET(self) -> None:
        if not self._path_ok():
            self._send_json(404, {"error": "not found"})
            return
        if not self._authorized():
            self._unauthorized()
            return
        session_id = self.headers.get("MCP-Session-Id")
        try:
            session = STATE.get_session(session_id)
        except GatewayError as exc:
            self._send_json(400, jsonrpc_error(None, -32000, str(exc)))
            return

        # Kelivo opens this GET after notifications/initialized. Keep an SSE
        # channel alive for server notifications and send harmless comments as
        # heartbeats. Tool results still return through the POST response.
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.send_header("MCP-Session-Id", session.session_id)
            self.send_header("X-Accel-Buffering", "no")
            self.end_headers()
            self.wfile.write(b": dsh-kelivo-mcp connected\n\n")
            self.wfile.flush()
            while not session.closed.wait(20):
                self.wfile.write(b": keepalive\n\n")
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, TimeoutError, OSError):
            pass
        finally:
            self.close_connection = True

    def do_DELETE(self) -> None:
        if not self._path_ok():
            self._send_json(404, {"error": "not found"})
            return
        if not self._authorized():
            self._unauthorized()
            return
        session_id = self.headers.get("MCP-Session-Id")
        if not session_id:
            self._send_bytes(400, b"", content_type="text/plain")
            return
        with STATE.lock:
            known = session_id in STATE.sessions
        if not known:
            self._send_bytes(404, b"", content_type="text/plain")
            return
        STATE.remove_session(session_id)
        self._send_bytes(204, b"", content_type="text/plain")


def _validate_config() -> None:
    if not MCP_TOKEN:
        raise SystemExit("KELIVO_MCP_TOKEN is not configured")
    if not MCP_PATH.startswith("/"):
        raise SystemExit("MCP_PATH must start with /")
    if not WORKSPACE_ROOT.is_dir():
        raise SystemExit(f"DSH_WORKSPACE_ROOT is missing: {WORKSPACE_ROOT}")
    if not DEFAULT_WORKSPACE.is_relative_to(WORKSPACE_ROOT):
        raise SystemExit("DSH_DEFAULT_WORKSPACE must stay under DSH_WORKSPACE_ROOT")


def main() -> None:
    _validate_config()
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    DEFAULT_WORKSPACE.mkdir(parents=True, exist_ok=True)
    server = GatewayHTTPServer((LISTEN_HOST, LISTEN_PORT), McpHttpHandler)
    cleanup_thread = threading.Thread(
        target=STATE.cleanup_loop,
        args=(STOP_EVENT,),
        daemon=True,
        name="mcp-session-cleanup",
    )
    cleanup_thread.start()

    def shutdown(signum: int, _frame: Any) -> None:
        LOG.info("received signal %s; shutting down", signum)
        STOP_EVENT.set()
        # BaseServer.shutdown() must run from a thread other than the one
        # currently inside serve_forever(), otherwise signal handling can deadlock.
        threading.Thread(target=server.shutdown, daemon=True).start()
        STATE.acp.stop()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    LOG.info("listening on %s:%s, MCP path %s", LISTEN_HOST, LISTEN_PORT, MCP_PATH)
    try:
        server.serve_forever(poll_interval=0.5)
    finally:
        STOP_EVENT.set()
        server.server_close()
        STATE.acp.stop()


if __name__ == "__main__":
    main()

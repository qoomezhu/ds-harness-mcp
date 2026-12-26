#!/usr/bin/env python3
"""Bridge Streamable HTTP or stdio MCP clients to `dsh --profile acp`."""
from __future__ import annotations

import argparse
import dataclasses
import hmac
import http.server
import json
import logging
import os
import pathlib
import queue
import secrets
import shlex
import signal
import subprocess
import sys
import threading
import time
import uuid
from typing import Any, BinaryIO, TextIO


LOG = logging.getLogger("dsh-kelivo-mcp")

LISTEN_HOST = os.environ.get("LISTEN_HOST", "127.0.0.1")
LISTEN_PORT = os.environ.get("LISTEN_PORT", "18790")
MCP_TOKEN = os.environ.get("KELIVO_MCP_TOKEN", "")
MCP_PATH = os.environ.get("MCP_PATH", "/mcp")
# Parse the CLI before deriving paths and the tools/list schema. Importing the
# gateway as a library must not consume the caller's command line.
MCP_TRANSPORT = os.environ.get("MCP_TRANSPORT", "http").strip().lower() or "http"


def choose_transport(argv: list[str] | None = None) -> str:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--transport", choices=("http", "stdio"))
    mode.add_argument("--stdio", dest="transport", action="store_const", const="stdio")
    mode.add_argument("--http", dest="transport", action="store_const", const="http")
    transport = parser.parse_args(argv).transport or MCP_TRANSPORT
    if transport not in ("http", "stdio"):
        parser.error("MCP_TRANSPORT must be http or stdio")
    return transport


if __name__ == "__main__":
    MCP_TRANSPORT = choose_transport()

DESKTOP_DEFAULT = MCP_TRANSPORT == "stdio" and "DSH_WORKSPACE_ROOT" not in os.environ
WORKSPACE_ROOT = (
    pathlib.Path.home() / ".local/share/ds-harness-mcp" if DESKTOP_DEFAULT
    else pathlib.Path(os.environ.get("DSH_WORKSPACE_ROOT", "/srv/agent"))
).resolve()
DEFAULT_WORKSPACE = pathlib.Path(
    os.environ.get("DSH_DEFAULT_WORKSPACE", str(WORKSPACE_ROOT / "workspaces/default"))
).resolve()
MAX_REQUEST_BYTES = int(os.environ.get("MCP_MAX_REQUEST_BYTES", str(2 * 1024 * 1024)))
MAX_TASK_BYTES = int(os.environ.get("DSH_MAX_TASK_BYTES", str(512 * 1024)))
# Cap on the assistant text buffered per turn before it is handed back to the
# client. Protects gateway memory when a model streams a very long reply.
MAX_OUTPUT_BYTES = int(os.environ.get("DSH_MAX_OUTPUT_BYTES", str(4 * 1024 * 1024)))
SESSION_IDLE_SECONDS = int(os.environ.get("MCP_SESSION_IDLE_SECONDS", str(24 * 3600)))
# Wall clock budget for one ACP turn. On expiry the gateway sends
# session/cancel upstream and stops waiting for the model.
PROMPT_TIMEOUT_SECONDS = int(os.environ.get("DSH_PROMPT_TIMEOUT_SECONDS", str(3600)))
DSH_ACP_COMMAND = os.environ.get("DSH_ACP_COMMAND", "").strip()
ACP_BIN = os.environ.get("DSH_BIN", "dsh")
ACP_PROFILE = os.environ.get("DSH_ACP_PROFILE", "acp")
ACP_START_DIR_TEXT = os.environ.get("DSH_ACP_DIR", "").strip()
ACP_START_DIR = (
    pathlib.Path(ACP_START_DIR_TEXT).resolve() if ACP_START_DIR_TEXT else None
)
ACP_NODE = os.environ.get("DSH_NODE", "node")
ACP_ENTRY = os.environ.get("DSH_ACP_ENTRY", "").strip()
ACP_CONFIG = os.environ.get("DSH_ACP_CONFIG", "cordis.yml")
ACP_POOL_SIZE = int(os.environ.get("DSH_ACP_POOL_SIZE", "2"))
DSH_RUNTIME_ROOT = pathlib.Path(
    os.environ.get("DSH_RUNTIME_ROOT", str(WORKSPACE_ROOT / ".dsh-runtime"))
).resolve()
DSH_BASE_URL = os.environ.get("DSH_BASE_URL", "")
INITIALIZE_PROTOCOL_VERSION = 1
GATEWAY_VERSION = "1.1.0"


def acp_command() -> list[str]:
    """Return the ACP child command line.

    Priority: explicit DSH_ACP_COMMAND (shell-quoted), legacy DSH_ACP_ENTRY
    example script, then the dsh launcher's `acp` profile (`dsh --profile acp`).
    """
    if DSH_ACP_COMMAND:
        try:
            return shlex.split(DSH_ACP_COMMAND)
        except ValueError as exc:
            raise GatewayError("Invalid DSH_ACP_COMMAND quoting") from exc
    if ACP_ENTRY:
        return [ACP_NODE, ACP_ENTRY, "-c", ACP_CONFIG]
    return [ACP_BIN, "--profile", ACP_PROFILE]


def acp_working_dir() -> pathlib.Path:
    """Return the ACP child's working directory, creating the runtime one."""
    if ACP_START_DIR is not None:
        if not ACP_START_DIR.is_dir():
            raise GatewayError(f"ACP working directory is missing: {ACP_START_DIR}")
        return ACP_START_DIR
    runtime = pathlib.Path(DSH_RUNTIME_ROOT)
    try:
        runtime.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise GatewayError(f"Could not create ACP runtime directory: {exc}") from exc
    return runtime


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
            "must stay under the workspace root."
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
                    "description": "Workspace path under the configured root; fixed after the first turn.",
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
    acp_worker: "AcpWorker | None" = None
    turn_lock: threading.Lock = dataclasses.field(default_factory=threading.Lock)
    closed: threading.Event = dataclasses.field(default_factory=threading.Event)

    def touch(self) -> None:
        self.last_seen = time.time()


class AcpWorker:
    """One ACP child process plus the per-process plumbing.

    Each worker owns exactly one subprocess and serves any number of ACP
    sessions. Turns on the same worker are serialized by its turn_lock;
    different workers run in parallel, which is what makes the pool useful.
    """

    def __init__(self) -> None:
        self.process: subprocess.Popen[str] | None = None
        self.write_lock = threading.Lock()
        self.pending: dict[str, queue.Queue[dict[str, Any]]] = {}
        self.pending_lock = threading.Lock()
        self.update_lock = threading.Lock()
        self.update_buffers: dict[str, list[str]] = {}
        self.update_bytes: dict[str, int] = {}
        self.update_truncated: set[str] = set()
        self.turn_lock = threading.Lock()
        self.last_used: float = 0.0
        self.sessions: set[str] = set()
        self.sessions_lock = threading.Lock()
        self.stopping = threading.Event()
        self.initialize_result: dict[str, Any] = {}

    # ---- process lifecycle -------------------------------------------------

    def _alive(self) -> bool:
        return self.process is not None and self.process.poll() is None

    def _command(self) -> list[str]:
        return acp_command()

    def _environment(self) -> dict[str, str]:
        env = os.environ.copy()
        env.pop("KELIVO_MCP_TOKEN", None)
        runtime = pathlib.Path(DSH_RUNTIME_ROOT)
        dsh_home = pathlib.Path(env.get("DSH_HOME") or runtime / "home").resolve()
        if DSH_BASE_URL:
            env["DEEPSEEK_BASE_URL"] = DSH_BASE_URL
        if ACP_ENTRY and not DSH_ACP_COMMAND:
            env.setdefault("DEEPSEEK_BASE_URL", "http://127.0.0.1:11434/v1")
            env["DSH_WORKSPACE"] = str(DEFAULT_WORKSPACE)
        else:
            env.pop("DSH_WORKSPACE", None)
        env.update(
            {
                "DSH_HOME": str(dsh_home),
                "DSH_PERMISSION_MODE": os.environ.get("DSH_PERMISSION_MODE", "workspace-write"),
                "HOME": str(runtime / "runtime-home"),
                "XDG_CACHE_HOME": str(runtime / "cache"),
                "XDG_CONFIG_HOME": str(runtime / "config"),
                "XDG_STATE_HOME": str(runtime / "state"),
                "DSH_TELEMETRY_DISABLED": os.environ.get("DSH_TELEMETRY_DISABLED", "1"),
                "PATH": env.get("DSH_PATH") or env.get("PATH") or os.defpath,
            }
        )
        return env

    def start(self) -> None:
        if self._alive():
            return
        self._terminate_process()
        command = self._command()
        if not command:
            raise GatewayError("ACP command is empty")
        cwd = acp_working_dir()
        if ACP_ENTRY and not DSH_ACP_COMMAND:
            if os.path.isabs(ACP_NODE) and not pathlib.Path(ACP_NODE).exists():
                raise GatewayError(f"Node executable is missing: {ACP_NODE}")
        try:
            self.process = subprocess.Popen(
                command,
                cwd=str(cwd),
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
        threading.Thread(target=self._read_stdout, daemon=True, name="dsh-acp-out").start()
        threading.Thread(target=self._read_stderr, daemon=True, name="dsh-acp-err").start()

        # ACP v1 handshake (dsh --profile acp). This is a protocol handshake
        # only and does not invoke the model.
        try:
            result = self.rpc(
                "initialize",
                {
                    "protocolVersion": INITIALIZE_PROTOCOL_VERSION,
                    "clientCapabilities": {},
                },
                timeout=90,
            )
            negotiated = result.get("protocolVersion")
            if type(negotiated) is not int or negotiated != INITIALIZE_PROTOCOL_VERSION:
                raise GatewayError("ACP protocol version mismatch: expected v1")
            self.initialize_result = result
        except Exception:
            # Do not leave a half-initialized child that future calls would
            # mistake for a healthy ACP process.
            self.stop()
            raise
        LOG.info("ACP worker started (pid %s)", self.process.pid)

    def _terminate_process(self) -> None:
        process = self.process
        self.process = None
        if process is None:
            return
        try:
            if process.stdin:
                process.stdin.close()
        except OSError:
            pass
        # DSH flushes session state on stdin EOF. Escalate only if it stalls.
        try:
            process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            process.terminate()
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        with self.pending_lock:
            self.pending.clear()
        with self.update_lock:
            self.update_buffers.clear()
            self.update_bytes.clear()
            self.update_truncated.clear()

    def stop(self) -> None:
        with self.sessions_lock:
            live = len(self.sessions)
        if live:
            LOG.info("Stopping ACP worker with %d live session(s)", live)
        self.stopping.set()
        self._terminate_process()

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
            except (ValueError, OSError) as exc:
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
                raise GatewayError(f"ACP error: {method}")
            result = response.get("result")
            if not isinstance(result, dict):
                raise GatewayError(f"Invalid ACP result: {method}")
            return result
        finally:
            with self.pending_lock:
                self.pending.pop(request_id, None)

    def notify(self, method: str, params: dict[str, Any]) -> None:
        """Send a notification without reserving a pending request ID."""
        self._send_raw({"jsonrpc": "2.0", "method": method, "params": params})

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
            with self.pending_lock:
                queues = list(self.pending.values()) if self.process is process else []
            for result_queue in queues:
                try:
                    result_queue.put_nowait({"error": {"code": -32000}})
                except queue.Full:
                    pass  # A final response arrived just before EOF.

    def _read_stderr(self) -> None:
        process = self.process
        if process is None or process.stderr is None:
            return
        try:
            # Provider diagnostics can include credentials or prompt contents.
            for _ in process.stderr:
                LOG.debug("ACP diagnostic suppressed")
        except OSError:
            pass

    def _handle_permission(self, message: dict[str, Any]) -> None:
        request_id = message.get("id")
        if request_id is None:
            return
        # The headless gateway has no human approver. Never grant escalation.
        outcome = {"outcome": "cancelled"}
        try:
            self._send_raw(
                {
                    "jsonrpc": "2.0",
                    "id": request_id,
                    "result": {"outcome": outcome},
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
        if kind != "agent_message_chunk":
            return
        content = update.get("content")
        if not isinstance(content, dict) or content.get("type") != "text":
            return
        text = content.get("text")
        if not isinstance(text, str) or not text:
            return
        acp_session_id = params.get("sessionId")
        if not isinstance(acp_session_id, str):
            return
        with self.update_lock:
            buffer = self.update_buffers.get(acp_session_id)
            if buffer is None:
                return
            if acp_session_id in self.update_truncated:
                return
            size = self.update_bytes.get(acp_session_id, 0) + len(text.encode("utf-8"))
            if size > MAX_OUTPUT_BYTES:
                self.update_truncated.add(acp_session_id)
                buffer.append(
                    f"\n[output truncated at {MAX_OUTPUT_BYTES} bytes]"
                )
                LOG.warning(
                    "ACP output truncated at %d bytes for session", MAX_OUTPUT_BYTES
                )
                return
            self.update_bytes[acp_session_id] = size
            buffer.append(text)

    def new_session(self, cwd: pathlib.Path) -> str:
        self.ensure_started()
        result = self.rpc(
            "session/new",
            {"cwd": str(cwd), "mcpServers": []},
            timeout=90,
        )
        session_id = result.get("sessionId")
        if not isinstance(session_id, str) or not session_id.strip():
            raise GatewayError("ACP session/new returned no session ID")
        return session_id

    def prompt(self, acp_session_id: str, task: str) -> str:
        self.ensure_started()
        with self.update_lock:
            self.update_buffers[acp_session_id] = []
            self.update_bytes[acp_session_id] = 0
            self.update_truncated.discard(acp_session_id)
        try:
            try:
                prompt_result = self.rpc(
                    "session/prompt",
                    {
                        "sessionId": acp_session_id,
                        "prompt": [{"type": "text", "text": task}],
                    },
                    timeout=PROMPT_TIMEOUT_SECONDS,
                )
            except GatewayError:
                # A timed-out turn must not keep burning model quota upstream.
                self._cancel_prompt(acp_session_id)
                raise
            stop_reason = str(prompt_result.get("stopReason") or "")
            with self.update_lock:
                text = "".join(self.update_buffers.get(acp_session_id, []))
            if stop_reason == "cancelled":
                raise GatewayError("ACP prompt was cancelled")
            if stop_reason == "max_tokens":
                raise GatewayError("ACP reached its token limit before completing the reply")
            if stop_reason != "end_turn" or not text.strip():
                raise GatewayError("ACP returned no complete assistant reply")
            return text.strip()
        finally:
            with self.update_lock:
                self.update_buffers.pop(acp_session_id, None)
                self.update_bytes.pop(acp_session_id, None)
                self.update_truncated.discard(acp_session_id)

    def _cancel_prompt(self, acp_session_id: str) -> None:
        """DSH handles session/cancel as a notification, not a request."""
        try:
            self.notify("session/cancel", {"sessionId": acp_session_id})
            LOG.info("Sent ACP session/cancel notification")
        except Exception as cancel_exc:
            # The transport itself is gone; stop the wedged worker so the pool
            # starts a clean replacement.
            LOG.warning("session/cancel notification failed: %s", cancel_exc)
            self.stopping.set()
            self._terminate_process()

    def close_session(self, session_id: str) -> None:
        capabilities = self.initialize_result.get("agentCapabilities") or {}
        sessions = capabilities.get("sessionCapabilities") or {}
        try:
            if "close" in sessions:
                self.rpc("session/close", {"sessionId": session_id}, timeout=5)
        except GatewayError:
            LOG.warning("Could not close ACP session")
        finally:
            self.forget_session(session_id)

    def _idle_for_reap(self) -> bool:
        """True when this worker holds no ACP session and is not mid-turn."""
        if self.turn_lock.locked() or self._alive() is False:
            return False
        with self.sessions_lock:
            return not self.sessions

    def note_session(self, acp_session_id: str) -> None:
        with self.sessions_lock:
            self.sessions.add(acp_session_id)

    def forget_session(self, acp_session_id: str) -> None:
        with self.sessions_lock:
            self.sessions.discard(acp_session_id)


class AcpPool:
    """Pool of ACP workers shared by all MCP sessions.

    Sessions are pinned to one worker so multi-turn context survives; the
    pool hands out the worker the session already used, else the least
    recently used live worker, else starts a new one up to ACP_POOL_SIZE.
    Workers above the pool size are reaped once they go idle.
    """

    def __init__(self) -> None:
        self.workers: list[AcpWorker] = []
        self.lock = threading.Lock()

    def _live_workers(self) -> list[AcpWorker]:
        return [w for w in self.workers if w._alive() and not w.stopping.is_set()]

    def acquire(self, previous: AcpWorker | None = None) -> AcpWorker:
        """Return a live worker, preferring the session's previous worker."""
        with self.lock:
            live = self._live_workers()
            if previous is not None and previous in live:
                return previous
            if live:
                # Prefer a worker that is not mid-turn.
                free = [w for w in live if not w.turn_lock.locked()]
                candidate = (free or live)[0] if (free or live) else None
                if candidate is not None:
                    return candidate
            worker = AcpWorker()
            self.workers.append(worker)
        worker.start()
        return worker

    def release(self, worker: AcpWorker) -> None:
        """Record turn completion and reap idle workers above pool size."""
        with self.lock:
            worker.last_used = time.time()
            live = [w for w in self.workers if w._alive() and not w.stopping.is_set()]
            # Drop dead workers from the registry first.
            self.workers = live
            reapable = [w for w in live if w is not worker and w._idle_for_reap()]
            # Keep the configured pool size; only surplus idle workers die.
            surplus = len(live) - ACP_POOL_SIZE
            victims = reapable[: max(0, surplus)]
        for victim in victims:
            victim.stopping.set()
            with self.lock:
                if victim in self.workers:
                    self.workers.remove(victim)
            victim.stop()

    def stop_all(self) -> None:
        with self.lock:
            workers = list(self.workers)
            self.workers.clear()
        for worker in workers:
            worker.stop()

    def health(self) -> dict[str, Any]:
        with self.lock:
            live = self._live_workers()
            return {"live_workers": len(live), "pool_size": ACP_POOL_SIZE}


class GatewayState:
    def __init__(self) -> None:
        self.sessions: dict[str, McpSession] = {}
        self.lock = threading.RLock()
        self.acp = AcpPool()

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
            if session is None:
                return
            session.closed.set()
        if session.acp_worker and session.acp_session_id:
            session.acp_worker.close_session(session.acp_session_id)

    def cleanup_loop(self, stop_event: threading.Event) -> None:
        while not stop_event.wait(300):
            cutoff = time.time() - SESSION_IDLE_SECONDS
            with self.lock:
                expired = [
                    sid
                    for sid, session in self.sessions.items()
                    if session.last_seen < cutoff and not session.turn_lock.locked()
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
    if payload.get("jsonrpc") != "2.0" or not isinstance(method, str):
        return jsonrpc_error(None, -32600, "Invalid JSON-RPC request"), supplied_session_id
    if "id" not in payload:
        # This server has no client-directed requests or notification side effects.
        return None, supplied_session_id
    if type(request_id) not in (str, int):
        return jsonrpc_error(None, -32600, "Invalid request id"), supplied_session_id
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
                        "version": GATEWAY_VERSION,
                    },
                },
            },
            session.session_id,
        )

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
    arguments = params.get("arguments", {})
    if not isinstance(arguments, dict):
        return jsonrpc_error(request_id, -32602, "tools/call arguments must be an object"), session.session_id

    if name == "dsh_ping":
        try:
            worker = STATE.acp.acquire(None)
            try:
                health = STATE.acp.health()
            finally:
                STATE.acp.release(worker)
            result = tool_text(
                f"DeepSeek Harness ACP backend is connected. {health['live_workers']}/{health['pool_size']} workers live."
            )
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

    with session.turn_lock:
        if session.closed.is_set():
            raise GatewayError("MCP session closed")
        requested_cwd = session.cwd if session.cwd and "cwd" not in arguments else validate_workspace(arguments.get("cwd"))
        if session.cwd is None:
            session.cwd = requested_cwd
        elif session.cwd != requested_cwd:
            return tool_response(
                request_id,
                tool_text(
                    f"This MCP session is bound to {session.cwd}; start a new MCP connection to use {requested_cwd}.",
                    is_error=True,
                ),
                session.session_id,
            )
        try:
            worker = STATE.acp.acquire(session.acp_worker)
            # If the ACP child was restarted, its in-memory session table
            # is gone. Start a fresh ACP session instead of sending an old
            # session ID into the new process.
            try:
                if session.acp_worker is not worker or session.acp_session_id is None:
                    if session.acp_worker is not None and session.acp_session_id:
                        session.acp_worker.forget_session(session.acp_session_id)
                    acp_id = worker.new_session(session.cwd)
                    with STATE.lock:
                        closed = session.closed.is_set()
                        if not closed:
                            worker.note_session(acp_id)
                            session.acp_session_id = acp_id
                            session.acp_worker = worker
                    if closed:
                        worker.close_session(acp_id)
                        raise GatewayError("MCP session closed")
                response = worker.prompt(session.acp_session_id, task)
            finally:
                STATE.acp.release(worker)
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
    server_version = f"dsh-kelivo-mcp/{GATEWAY_VERSION}"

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


# ---- MCP stdio transport ---------------------------------------------------


def handle_stdio_payload(payload: Any, session_id: str | None) -> tuple[Any, str | None]:
    if isinstance(payload, list) and payload:
        replies = []
        for item in payload:
            reply, session_id = _stdio_request(item, session_id)
            if reply is not None:
                replies.append(reply)
        return replies or None, session_id
    return _stdio_request(payload, session_id)


def _stdio_request(payload: Any, session_id: str | None) -> tuple[Any, str | None]:
    if not isinstance(payload, dict):
        return jsonrpc_error(None, -32600, "Invalid JSON-RPC request"), session_id
    try:
        return handle_rpc(payload, session_id)
    except GatewayError as exc:
        return jsonrpc_error(payload.get("id"), -32000, str(exc)), session_id
    except Exception:
        LOG.exception("Unhandled MCP stdio request failure")
        return jsonrpc_error(payload.get("id"), -32603, "Internal gateway error"), session_id


def serve_stdio(instream: BinaryIO | TextIO | None = None, outstream: TextIO | None = None) -> int:
    """One MCP session per pipe. Only JSON-RPC replies go to stdout."""
    source = instream if instream is not None else sys.stdin.buffer
    sink = outstream if outstream is not None else sys.stdout
    session_id = None
    limit = MAX_REQUEST_BYTES + 2  # Allow CRLF after the payload.
    try:
        while raw := source.readline(limit):
            try:
                data = raw.encode() if isinstance(raw, str) else raw
                line = data.removesuffix(b"\n").removesuffix(b"\r")
                if len(line) > MAX_REQUEST_BYTES:
                    while data and not data.endswith(b"\n"):
                        rest = source.readline(limit)
                        data = rest.encode() if isinstance(rest, str) else rest
                    response = jsonrpc_error(None, -32600, "Request exceeds MCP_MAX_REQUEST_BYTES")
                elif not line.strip():
                    continue
                else:
                    payload = json.loads(line.decode("utf-8"))
                    response, session_id = handle_stdio_payload(payload, session_id)
            except (ValueError, RecursionError):
                response = jsonrpc_error(None, -32700, "Parse error")
            if response is not None:
                sink.write(json.dumps(response, separators=(",", ":")) + "\n")
                sink.flush()
    finally:
        try:
            if session_id is not None:
                STATE.remove_session(session_id)
        finally:
            STATE.acp.stop_all()
    return 0


def _validate_config(transport: str = "http") -> None:
    if transport == "http":
        if not MCP_TOKEN:
            raise SystemExit("KELIVO_MCP_TOKEN is not configured")
        if not MCP_PATH.startswith("/"):
            raise SystemExit("MCP_PATH must start with /")
    if min(MAX_REQUEST_BYTES, MAX_TASK_BYTES, MAX_OUTPUT_BYTES, ACP_POOL_SIZE, PROMPT_TIMEOUT_SECONDS) <= 0:
        raise SystemExit("Size limits, pool size and timeout must be positive")
    if not DEFAULT_WORKSPACE.is_relative_to(WORKSPACE_ROOT):
        raise SystemExit("DSH_DEFAULT_WORKSPACE must stay under DSH_WORKSPACE_ROOT")
    if DESKTOP_DEFAULT:
        WORKSPACE_ROOT.mkdir(mode=0o700, parents=True, exist_ok=True)
    if not WORKSPACE_ROOT.is_dir():
        raise SystemExit(f"DSH_WORKSPACE_ROOT is missing: {WORKSPACE_ROOT}")


def main() -> None:
    transport = MCP_TRANSPORT
    _validate_config(transport)
    logging.basicConfig(
        stream=sys.stderr,
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    DEFAULT_WORKSPACE.mkdir(parents=True, exist_ok=True)
    if transport == "stdio":
        def exit_stdio(signum: int, frame: Any) -> None:
            raise SystemExit(0)

        signal.signal(signal.SIGTERM, exit_stdio)
        try:
            serve_stdio()
        except (BrokenPipeError, KeyboardInterrupt):
            return
        return
    server = GatewayHTTPServer((LISTEN_HOST, int(LISTEN_PORT)), McpHttpHandler)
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
        STATE.acp.stop_all()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    LOG.info("listening on %s:%s, MCP path %s", LISTEN_HOST, LISTEN_PORT, MCP_PATH)
    try:
        server.serve_forever(poll_interval=0.5)
    finally:
        STOP_EVENT.set()
        server.server_close()
        STATE.acp.stop_all()


if __name__ == "__main__":
    main()

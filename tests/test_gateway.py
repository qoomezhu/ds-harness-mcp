#!/usr/bin/env python3
"""Offline unit tests for the dsh-kelivo-mcp gateway (no network, no ACP).

Runs the real gateway.py handlers with a fake ACP child so the JSON-RPC /
session / SSE logic can be regression-tested anywhere.
"""
import importlib.util
import io
import json
import os
import pathlib
import tempfile
import sys
import threading
import time
import unittest
from unittest import mock

HERE = pathlib.Path(__file__).resolve().parent
GATEWAY = HERE.parent / "gateway.py"

_workdir = tempfile.TemporaryDirectory()
unittest.addModuleCleanup(_workdir.cleanup)
spec = importlib.util.spec_from_file_location("gateway", GATEWAY)
gw = importlib.util.module_from_spec(spec)
sys.modules["gateway"] = gw
with mock.patch.dict(os.environ, {"DSH_WORKSPACE_ROOT": _workdir.name}, clear=True):
    spec.loader.exec_module(gw)


class FakeAcpWorker(gw.AcpWorker):
    """Replace the subprocess plumbing with canned behaviour."""

    def __init__(self):
        super().__init__()
        self.prompts = []
        self.fail_new = False
        self.fail_prompt = False
        self._alive = True
        self.generation = 1

    def _alive(self):
        return self._alive

    def start(self):
        self.generation += 1
        self._alive = True

    def ensure_started(self):
        if not self._alive:
            self.start()

    def new_session(self, cwd):
        self.ensure_started()
        if self.fail_new:
            raise gw.GatewayError("ACP error session/new: boom")
        return "acp-1"

    def prompt(self, acp_session_id, task):
        self.ensure_started()
        self.prompts.append((acp_session_id, task))
        if self.fail_prompt:
            raise gw.GatewayError("ACP timeout: session/prompt")
        return "echo: " + task


class FakePool(gw.AcpPool):
    """Pool that always hands out the same fake worker."""

    def __init__(self):
        super().__init__()
        self.worker = FakeAcpWorker()

    def acquire(self, previous=None):
        return self.worker

    def release(self, worker):
        pass

    def stop_all(self):
        pass

    def health(self):
        return {"live_workers": 1, "pool_size": gw.ACP_POOL_SIZE}


def reset_state():
    gw.STATE = gw.GatewayState()
    gw.STATE.acp = FakePool()
    return gw.STATE


class ProtocolTests(unittest.TestCase):
    def test_initialize_returns_session_and_protocol(self):
        state = reset_state()
        resp, sid = gw.handle_rpc(
            {"jsonrpc": "2.0", "id": 1, "method": "initialize",
             "params": {"protocolVersion": "2025-03-26"}},
            None,
        )
        self.assertEqual(resp["result"]["protocolVersion"], "2025-03-26")
        self.assertTrue(sid)
        self.assertIn(sid, state.sessions)

    def test_unknown_protocol_falls_back(self):
        reset_state()
        resp, sid = gw.handle_rpc(
            {"jsonrpc": "2.0", "id": 2, "method": "initialize",
             "params": {"protocolVersion": "1999-01-01"}},
            None,
        )
        self.assertEqual(resp["result"]["protocolVersion"], gw.SELECTED_PROTOCOL)

    def test_tools_list_shape(self):
        state = reset_state()
        _, sid = gw.handle_rpc(
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}, None
        )
        resp, _ = gw.handle_rpc({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}, sid)
        names = [t["name"] for t in resp["result"]["tools"]]
        self.assertEqual(names, ["dsh_ping", "dsh_prompt"])

    def test_missing_session_rejected(self):
        reset_state()
        with self.assertRaises(gw.GatewayError):
            gw.handle_rpc({"jsonrpc": "2.0", "id": 3, "method": "tools/list"}, None)

    def test_method_not_found(self):
        reset_state()
        _, sid = gw.handle_rpc(
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}, None
        )
        resp, _ = gw.handle_rpc({"jsonrpc": "2.0", "id": 9, "method": "bogus/method"}, sid)
        self.assertEqual(resp["error"]["code"], -32601)

    def test_initialize_with_existing_session_reuses_it(self):
        state = reset_state()
        _, sid = gw.handle_rpc(
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}, None
        )
        _, sid2 = gw.handle_rpc(
            {"jsonrpc": "2.0", "id": 2, "method": "initialize", "params": {}}, sid
        )
        self.assertEqual(sid, sid2)
        self.assertEqual(len(state.sessions), 1)


class PromptTests(unittest.TestCase):
    def _session(self):
        reset_state()
        _, sid = gw.handle_rpc(
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}, None
        )
        return sid

    def _call(self, sid, arguments, req_id=5):
        return gw.handle_rpc(
            {
                "jsonrpc": "2.0",
                "id": req_id,
                "method": "tools/call",
                "params": {"name": "dsh_prompt", "arguments": arguments},
            },
            sid,
        )

    def test_prompt_roundtrip(self):
        sid = self._session()
        resp, out_sid = self._call(sid, {"task": "hello"})
        self.assertEqual(out_sid, sid)
        self.assertEqual(resp["result"]["content"][0]["text"], "echo: hello")
        self.assertNotIn("isError", resp["result"])

    def test_empty_task_rejected(self):
        sid = self._session()
        resp, _ = self._call(sid, {"task": "   "})
        self.assertEqual(resp["error"]["code"], -32602)

    def test_oversize_task_rejected(self):
        sid = self._session()
        with mock.patch.object(gw, "MAX_TASK_BYTES", 8):
            resp, _ = self._call(sid, {"task": "x" * 100})
        self.assertEqual(resp["error"]["code"], -32602)

    def test_cwd_locked_after_first_turn(self):
        sid = self._session()
        self._call(sid, {"task": "one", "cwd": str(gw.DEFAULT_WORKSPACE)})
        resp, _ = self._call(sid, {"task": "two", "cwd": str(gw.WORKSPACE_ROOT)})
        self.assertTrue(resp["result"].get("isError"))

    def test_cwd_escape_rejected(self):
        sid = self._session()
        with self.assertRaises(gw.GatewayError) as ctx:
            self._call(sid, {"task": "x", "cwd": "/etc"})
        self.assertIn("must stay under", str(ctx.exception))

    def test_acp_crash_mid_life_creates_new_session(self):
        sid = self._session()
        self._call(sid, {"task": "one"})
        acp = gw.STATE.acp.worker
        old_generation = acp.generation
        acp._alive = False          # simulate dead child
        acp.fail_new = False
        resp, _ = self._call(sid, {"task": "two"})
        self.assertEqual(resp["result"]["content"][0]["text"], "echo: two")
        self.assertGreater(acp.generation, old_generation)

    def test_acp_prompt_error_is_tool_error(self):
        sid = self._session()
        gw.STATE.acp.worker.fail_prompt = True
        resp, _ = self._call(sid, {"task": "boom"})
        self.assertTrue(resp["result"].get("isError"))
        self.assertIn("failed", resp["result"]["content"][0]["text"])

    def test_unknown_tool(self):
        sid = self._session()
        resp, _ = self._call(sid, {}, req_id=5)
        resp, _ = gw.handle_rpc(
            {"jsonrpc": "2.0", "id": 6, "method": "tools/call",
             "params": {"name": "nope", "arguments": {}}},
            sid,
        )
        self.assertTrue(resp["result"].get("isError"))

    def test_ping(self):
        self._session()
        resp, _ = gw.handle_rpc(
            {"jsonrpc": "2.0", "id": 7, "method": "tools/call",
             "params": {"name": "dsh_ping", "arguments": {}}},
            self._session_id,
        )
        self.assertFalse(resp["result"].get("isError"))

    def test_session_expiration_removes_session(self):
        state = reset_state()
        session = state.new_session("2025-03-26")
        session.last_seen = time.time() - (gw.SESSION_IDLE_SECONDS + 10)
        # cleanup_loop polls every 300s; shrink the poll interval by patching
        # the wait timeout via monkeypatching threading.Event.wait is fragile,
        # so instead simulate one loop iteration directly:
        cutoff = time.time() - gw.SESSION_IDLE_SECONDS
        expired = [sid for sid, s in state.sessions.items() if s.last_seen < cutoff]
        for sid in expired:
            state.remove_session(sid)
        self.assertNotIn(session.session_id, state.sessions)
        self.assertTrue(session.closed.is_set())

    def setUp(self):
        self.session_id = None

    @property
    def _session_id(self):
        if self.session_id is None:
            _, self.session_id = gw.handle_rpc(
                {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}, None
            )
        return self.session_id


class HardeningTests(unittest.TestCase):
    """Tests for the pool / output-cap / cancel hardening."""

    def _session(self):
        reset_state()
        _, sid = gw.handle_rpc(
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}, None
        )
        return sid

    def test_output_truncated_at_cap(self):
        """Streamed text beyond MAX_OUTPUT_BYTES is cut with a marker."""
        worker = gw.AcpWorker()
        with mock.patch.object(gw, "MAX_OUTPUT_BYTES", 10):
            worker.update_buffers["s1"] = []
            worker.update_bytes["s1"] = 0
            for _ in range(5):
                worker._handle_update(
                    {
                        "method": "session/update",
                        "params": {
                            "sessionId": "s1",
                            "update": {
                                "sessionUpdate": "agent_message_chunk",
                                "content": {"type": "text", "text": "0123456789"},
                            },
                        },
                    }
                )
        joined = "".join(worker.update_buffers["s1"])
        self.assertIn("[output truncated at 10 bytes]", joined)
        # Exactly one payload of 10 bytes + the truncation marker is kept.
        self.assertEqual(joined, "0123456789\n[output truncated at 10 bytes]")
        # Further chunks are dropped entirely.
        self.assertIn("s1", worker.update_truncated)

    def test_prompt_timeout_sends_cancel(self):
        """A failed prompt triggers a best-effort session/cancel notification."""
        worker = gw.AcpWorker()
        sent = []
        notified = []

        def fake_rpc(method, params, timeout=0):
            sent.append(method)
            if method == "session/prompt":
                raise gw.GatewayError("ACP timeout: session/prompt")
            return {}

        worker.rpc = fake_rpc
        worker.notify = lambda method, params: notified.append((method, params))
        worker.ensure_started = lambda: None
        with mock.patch.object(gw, "PROMPT_TIMEOUT_SECONDS", 5):
            with self.assertRaises(gw.GatewayError):
                worker.prompt("s1", "task")
        self.assertEqual(sent, ["session/prompt"])
        # session/cancel is a notification, never a request.
        self.assertEqual(notified, [("session/cancel", {"sessionId": "s1"})])
        self.assertFalse(worker.stopping.is_set())

    def test_prompt_failure_without_cancel_recycles_worker(self):
        """If the cancel notification cannot be written, the worker is recycled."""
        worker = gw.AcpWorker()
        terminated = []
        worker._terminate_process = lambda: terminated.append(True)

        def always_fails(method, params, timeout=0):
            raise gw.GatewayError("nope")

        def notify_fails(method, params):
            raise gw.GatewayError("ACP stdin failed: broken pipe")

        worker.rpc = always_fails
        worker.notify = notify_fails
        worker.ensure_started = lambda: None
        with self.assertRaises(gw.GatewayError):
            worker.prompt("s1", "task")
        self.assertTrue(terminated)
        self.assertTrue(worker.stopping.is_set())

    def test_pool_pins_session_to_worker(self):
        """acquire() returns the same worker for the same session."""
        pool = gw.AcpPool()
        worker = gw.AcpWorker()
        pool.workers = [worker]
        with mock.patch.object(gw.AcpPool, "_live_workers", return_value=[worker]):
            with mock.patch.object(gw.AcpWorker, "start", lambda self: None):
                self.assertIs(pool.acquire(None), worker)
                self.assertIs(pool.acquire(worker), worker)

    def test_pool_creates_new_worker_when_previous_dead(self):
        pool = gw.AcpPool()
        dead = gw.AcpWorker()
        dead.stopping.set()
        fresh = gw.AcpWorker()
        with mock.patch.object(gw.AcpPool, "_live_workers", return_value=[fresh]):
            self.assertIs(pool.acquire(dead), fresh)

    def test_pool_release_reaps_surplus_idle_workers(self):
        """Idle workers above ACP_POOL_SIZE are stopped on release."""
        pool = gw.AcpPool()
        keep = gw.AcpWorker()
        surplus = gw.AcpWorker()
        pool.workers = [keep, surplus]
        stopped = []
        surplus.stop = lambda: stopped.append(True)
        with mock.patch.object(gw, "ACP_POOL_SIZE", 1):
            with mock.patch.object(
                gw.AcpWorker, "_alive", lambda self: True
            ):
                with mock.patch.object(
                    gw.AcpWorker, "_idle_for_reap", lambda self: self is surplus
                ):
                    pool.release(keep)
        self.assertEqual(len(stopped), 1)
        self.assertNotIn(surplus, pool.workers)


class WorkspaceTests(unittest.TestCase):
    def test_default_workspace_under_root(self):
        candidate = gw.validate_workspace(None)
        self.assertEqual(candidate, gw.DEFAULT_WORKSPACE)

    def test_rejects_outside_root(self):
        with self.assertRaises(gw.GatewayError):
            gw.validate_workspace("/etc")

    def test_creates_nested_workspace(self):
        nested = gw.WORKSPACE_ROOT / "dsh-test-nested"
        self.assertEqual(gw.validate_workspace(str(nested)), nested.resolve())
        nested.rmdir()


class HelpersTests(unittest.TestCase):
    def test_choose_protocol_known(self):
        for p in gw.SUPPORTED_PROTOCOLS:
            self.assertEqual(gw.choose_protocol(p), p)

    def test_choose_protocol_unknown(self):
        self.assertEqual(gw.choose_protocol("x"), gw.SELECTED_PROTOCOL)

    def test_jsonrpc_error_shape(self):
        err = gw.jsonrpc_error(7, -32601, "nope")
        self.assertEqual(err["id"], 7)
        self.assertEqual(err["error"]["code"], -32601)


class FakeProcess:
    """Minimal Popen stand-in for ACP worker lifecycle tests."""

    def __init__(self, stdout_lines=(), stderr_lines=()):
        self.pid = 4242
        self.stdin = io.StringIO()
        self.stdout = iter(list(stdout_lines))
        self.stderr = iter(list(stderr_lines))
        self.terminated = False
        self.killed = False

    def poll(self):
        return 0 if (self.terminated or self.killed) else None

    def terminate(self):
        self.terminated = True

    def wait(self, timeout=None):
        return 0

    def kill(self):
        self.killed = True


class RecordingPool(FakePool):
    def __init__(self, stopped):
        super().__init__()
        self.stopped = stopped

    def stop_all(self):
        self.stopped.append(True)


class LatestAcpCompatTests(unittest.TestCase):
    """DSH command, ACP v1 handshake, session lifetime and cancellation."""

    def test_acp_command_from_explicit_env(self):
        command = "/opt/dsh/bin/dsh --profile acp --patch '/etc/dsh/my patch.yml'"
        with mock.patch.object(gw, "DSH_ACP_COMMAND", command):
            self.assertEqual(gw.acp_command(), ["/opt/dsh/bin/dsh", "--profile", "acp",
                                                "--patch", "/etc/dsh/my patch.yml"])

    def test_no_silent_permission_grant(self):
        worker = gw.AcpWorker()
        replies = []
        worker._send_raw = replies.append
        options = [{"optionId": "allow-once", "kind": "allow_once"},
                   {"optionId": "reject-once", "kind": "reject_once"}]
        worker._handle_permission({"id": 0, "params": {"options": options}})
        self.assertEqual(replies[0]["result"]["outcome"], {"outcome": "cancelled"})

    def test_close_only_when_advertised_and_only_once(self):
        for capabilities, count in [({}, 0), ({"close": {}}, 1)]:
            state = gw.GatewayState()
            session = state.new_session(gw.SELECTED_PROTOCOL)
            worker = session.acp_worker = gw.AcpWorker()
            worker.initialize_result = {"agentCapabilities": {"sessionCapabilities": capabilities}}
            worker.rpc = mock.Mock(return_value={})
            session.acp_session_id = "bound"
            worker.note_session("bound")
            state.remove_session(session.session_id)
            state.remove_session(session.session_id)
            self.assertEqual(worker.rpc.call_count, count)
            if count:
                self.assertEqual(worker.rpc.call_args.args, ("session/close", {"sessionId": "bound"}))
            self.assertFalse(worker.sessions)

    def test_only_matching_text_reaches_reply(self):
        worker = gw.AcpWorker()
        worker.ensure_started = lambda: None

        def turn(*args, **kwargs):
            for sid, kind, text in [("other", "agent_message_chunk", "unrelated"),
                                     ("mine", "agent_thought_chunk", "ignored"),
                                     ("mine", "agent_message_chunk", "visible")]:
                worker._handle_update({"params": {"sessionId": sid, "update": {
                    "sessionUpdate": kind, "content": {"type": "text", "text": text}}}})
            return {"stopReason": "end_turn"}

        worker.rpc = turn
        self.assertEqual(worker.prompt("mine", "task"), "visible")

    def test_incomplete_prompt_is_not_success(self):
        for result in [{}, {"stopReason": "cancelled"}, {"stopReason": "max_tokens"}]:
            worker = gw.AcpWorker()
            worker.ensure_started = lambda: None
            worker.rpc = mock.Mock(return_value=result)
            with self.assertRaises(gw.GatewayError):
                worker.prompt("s", "task")

    def test_acp_command_defaults_to_dsh_profile_acp(self):
        with mock.patch.object(gw, "DSH_ACP_COMMAND", ""), \
             mock.patch.object(gw, "ACP_ENTRY", ""), \
             mock.patch.object(gw, "ACP_BIN", "dsh"), \
             mock.patch.object(gw, "ACP_PROFILE", "acp"):
            self.assertEqual(gw.acp_command(), ["dsh", "--profile", "acp"])

    def test_environment_uses_explicit_dsh_home_and_preserves_path(self):
        worker = gw.AcpWorker()
        with mock.patch.object(gw, "DSH_RUNTIME_ROOT", "/tmp/dsh-runtime-test"), \
             mock.patch.dict(gw.os.environ, {"PATH": "/custom/bin", "DSH_HOME": "/tmp/dsh-home-test",
                                              "KELIVO_MCP_TOKEN": "fixture"}, clear=True):
            env = worker._environment()
        self.assertNotIn("KELIVO_MCP_TOKEN", env)
        self.assertNotIn("DEEPSEEK_BASE_URL", env)
        self.assertEqual(env["DSH_HOME"], "/tmp/dsh-home-test")
        self.assertEqual(env["PATH"], "/custom/bin")
        self.assertEqual(env["DSH_TELEMETRY_DISABLED"], "1")
        self.assertNotIn("DSH_WORKSPACE", env)

    def test_acp_command_legacy_entry_fallback(self):
        with mock.patch.object(gw, "DSH_ACP_COMMAND", ""), \
             mock.patch.object(gw, "ACP_ENTRY", "/opt/acp-demo/lib/bin.js"), \
             mock.patch.object(gw, "ACP_NODE", "node"), \
             mock.patch.object(gw, "ACP_CONFIG", "cordis.yml"):
            self.assertEqual(
                gw.acp_command(),
                ["node", "/opt/acp-demo/lib/bin.js", "-c", "cordis.yml"],
            )

    def test_initialize_handshake_sends_acp_v1_and_records_capabilities(self):
        worker = gw.AcpWorker()
        calls = []
        init_result = {
            "protocolVersion": 1,
            "agentCapabilities": {
                "mcpCapabilities": {"http": True},
                "sessionCapabilities": {"close": {}, "list": {}, "resume": {}},
            },
            "authMethods": [],
        }

        def fake_rpc(method, params, *, timeout):
            calls.append((method, params))
            return init_result

        worker.rpc = fake_rpc
        with mock.patch.object(gw.subprocess, "Popen", return_value=FakeProcess()):
            worker.start()
        method, params = calls[0]
        self.assertEqual(method, "initialize")
        self.assertEqual(params["protocolVersion"], 1)
        self.assertEqual(params["clientCapabilities"], {})
        self.assertEqual(worker.initialize_result, init_result)

    def test_initialize_rejects_incompatible_protocol_version(self):
        worker = gw.AcpWorker()
        worker.rpc = lambda method, params, *, timeout: {"protocolVersion": 2}
        fake = FakeProcess()
        with mock.patch.object(gw.subprocess, "Popen", return_value=fake):
            with self.assertRaises(gw.GatewayError) as ctx:
                worker.start()
        self.assertIn("protocol version mismatch", str(ctx.exception))
        self.assertIsNone(worker.process)

    def test_cancel_is_notification_without_id_or_reason(self):
        worker = gw.AcpWorker()
        sent = []
        worker._send_raw = lambda message: sent.append(message)
        worker._cancel_prompt("acp-1")
        self.assertEqual(len(sent), 1)
        self.assertEqual(
            sent[0],
            {
                "jsonrpc": "2.0",
                "method": "session/cancel",
                "params": {"sessionId": "acp-1"},
            },
        )
        self.assertNotIn("id", sent[0])
        self.assertNotIn("reason", sent[0]["params"])
        self.assertFalse(worker.stopping.is_set())

    def test_notify_writes_newline_json_without_id(self):
        worker = gw.AcpWorker()
        fake = FakeProcess()
        worker.process = fake
        worker.notify("session/cancel", {"sessionId": "s1"})
        raw = fake.stdin.getvalue()
        self.assertTrue(raw.endswith("\n"))
        self.assertEqual(
            json.loads(raw),
            {"jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": "s1"}},
        )


class StdioTransportTests(unittest.TestCase):
    """MCP stdio transport: newline-delimited JSON-RPC on stdin/stdout."""

    def _serve(self, messages):
        reset_state()
        instream = io.StringIO("".join(json.dumps(m) + "\n" for m in messages))
        outstream = io.StringIO()
        code = gw.serve_stdio(instream, outstream)
        self.assertEqual(code, 0)
        return [json.loads(line) for line in outstream.getvalue().splitlines()]

    def test_initialize_then_tools_list_uses_implicit_session(self):
        responses = self._serve(
            [
                {"jsonrpc": "2.0", "id": 1, "method": "initialize",
                 "params": {"protocolVersion": "2025-03-26"}},
                {"jsonrpc": "2.0", "method": "notifications/initialized"},
                {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
            ]
        )
        self.assertEqual(len(responses), 2)
        self.assertEqual(responses[0]["result"]["protocolVersion"], "2025-03-26")
        names = [t["name"] for t in responses[1]["result"]["tools"]]
        self.assertEqual(names, ["dsh_ping", "dsh_prompt"])

    def test_tools_call_prompt_roundtrip(self):
        responses = self._serve(
            [
                {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
                {"jsonrpc": "2.0", "id": 2, "method": "tools/call",
                 "params": {"name": "dsh_prompt", "arguments": {"task": "hello"}}},
            ]
        )
        self.assertEqual(responses[1]["result"]["content"][0]["text"], "echo: hello")
        self.assertNotIn("isError", responses[1]["result"])

    def test_tools_list_before_initialize_is_error(self):
        responses = self._serve(
            [{"jsonrpc": "2.0", "id": 1, "method": "tools/list"}]
        )
        self.assertEqual(responses[0]["error"]["code"], -32000)
        self.assertIn("MCP-Session-Id", responses[0]["error"]["message"])

    def test_parse_error_and_invalid_request(self):
        reset_state()
        outstream = io.StringIO()
        gw.serve_stdio(io.StringIO("not json\n[1]\n"), outstream)
        lines = [json.loads(line) for line in outstream.getvalue().splitlines()]
        self.assertEqual(lines[0]["error"]["code"], -32700)
        self.assertIsNone(lines[0]["id"])
        # A batch whose members are all invalid answers with an array of errors.
        self.assertEqual(lines[1][0]["error"]["code"], -32600)

    def test_notifications_never_reply_or_execute_tools(self):
        messages = [
            {"jsonrpc": "2.0", "id": 1, "method": "initialize"},
            {"jsonrpc": "2.0", "method": "notifications/progress", "params": {}},
            {"jsonrpc": "2.0", "method": "tools/call", "params": {"name": "dsh_prompt",
             "arguments": {"task": "never run"}}},
            {"jsonrpc": "2.0", "id": "ok", "method": "ping"},
        ]
        frames = self._serve(messages)
        self.assertEqual([f["id"] for f in frames], [1, "ok"])
        self.assertFalse(gw.STATE.acp.worker.prompts)

    def test_batch_keeps_each_id_and_connection(self):
        replies = self._serve([[
            {"jsonrpc": "2.0", "id": 0, "method": "tools/list"},
            {"jsonrpc": "2.0", "id": 1, "method": "initialize"},
            {"jsonrpc": "2.0", "method": "notifications/initialized"},
        ], {"jsonrpc": "2.0", "id": 2, "method": "tools/list"}])
        self.assertEqual([f["id"] for f in replies[0]], [0, 1])
        self.assertIn("error", replies[0][0])
        self.assertIn("tools", replies[1]["result"])

    def test_oversize_and_malformed_frames_recover(self):
        reset_state()
        out = io.StringIO()
        stream = io.BytesIO(b'\xff\n' + b' ' * 150 + b'{}\n' +
                            b'{"jsonrpc":"2.0","id":2,"method":"ping"}\r\n')
        with mock.patch.object(gw, "MAX_REQUEST_BYTES", 64):
            gw.serve_stdio(stream, out)
        frames = [json.loads(line) for line in out.getvalue().splitlines()]
        self.assertEqual([f['error']['code'] for f in frames[:2]], [-32700, -32600])
        self.assertEqual(frames[2]['id'], 2)

    def test_broken_writer_still_cleans_up(self):
        state = reset_state()
        state.acp.stop_all = mock.Mock()
        out = mock.Mock()
        out.write.side_effect = BrokenPipeError()
        try:
            gw.serve_stdio(io.StringIO('{"jsonrpc":"2.0","id":1,"method":"initialize"}\n'), out)
        except BrokenPipeError:
            pass
        self.assertFalse(state.sessions)
        state.acp.stop_all.assert_called_once()

    def test_eof_tears_down_sessions_and_stops_pool(self):
        reset_state()
        stopped = []
        gw.STATE.acp = RecordingPool(stopped)
        outstream = io.StringIO()
        gw.serve_stdio(
            io.StringIO(json.dumps(
                {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}
            ) + "\n"),
            outstream,
        )
        self.assertEqual(gw.STATE.sessions, {})
        self.assertTrue(stopped)


class TransportSelectionTests(unittest.TestCase):
    def test_default_transport_is_http(self):
        with mock.patch.object(gw, "MCP_TRANSPORT", "http"):
            self.assertEqual(gw.choose_transport([]), "http")

    def test_stdio_flag_selects_stdio(self):
        with mock.patch.object(gw, "MCP_TRANSPORT", "http"):
            self.assertEqual(gw.choose_transport(["--stdio"]), "stdio")

    def test_env_selects_stdio(self):
        with mock.patch.object(gw, "MCP_TRANSPORT", "stdio"):
            self.assertEqual(gw.choose_transport([]), "stdio")

    def test_http_flag_overrides_env(self):
        with mock.patch.object(gw, "MCP_TRANSPORT", "stdio"):
            self.assertEqual(gw.choose_transport(["--http"]), "http")

    def test_explicit_transport_and_conflicts(self):
        self.assertEqual(gw.choose_transport(["--transport", "stdio"]), "stdio")
        self.assertEqual(gw.choose_transport(["--transport=http"]), "http")
        with self.assertRaises(SystemExit):
            gw.choose_transport(["--stdio", "--http"])

    def test_desktop_launch_without_server_directories(self):
        with tempfile.TemporaryDirectory() as home:
            run = gw.subprocess.run(
                [sys.executable, str(GATEWAY), "--transport", "stdio"],
                env={"HOME": home, "LISTEN_PORT": "not-a-port"},
                input=('{"jsonrpc":"2.0","method":"initialize","id":0}\n'
                       '{"jsonrpc":"2.0","method":"tools/list","id":1}\n'),
                capture_output=True, text=True, timeout=15,
            )
            self.assertEqual(run.returncode, 0, run.stderr)
            init, listing = map(json.loads, run.stdout.splitlines())
            self.assertEqual(init["id"], 0)
            expected = pathlib.Path(home).resolve() / ".local/share/ds-harness-mcp/workspaces/default"
            self.assertTrue(expected.is_dir())
            prompt = next(t for t in listing["result"]["tools"] if t["name"] == "dsh_prompt")
            self.assertEqual(prompt["inputSchema"]["properties"]["cwd"]["default"], str(expected))

    def test_unknown_argument_rejected(self):
        with mock.patch.object(gw, "MCP_TRANSPORT", "http"):
            with self.assertRaises(SystemExit):
                gw.choose_transport(["--bogus"])

    def test_unknown_transport_rejected(self):
        with mock.patch.object(gw, "MCP_TRANSPORT", "quic"):
            with self.assertRaises(SystemExit):
                gw.choose_transport([])

    def test_stdio_does_not_require_bearer_token(self):
        with mock.patch.object(gw, "MCP_TOKEN", ""):
            gw._validate_config("stdio")

    def test_http_requires_bearer_token(self):
        with mock.patch.object(gw, "MCP_TOKEN", ""):
            with self.assertRaises(SystemExit):
                gw._validate_config("http")


if __name__ == "__main__":
    unittest.main(verbosity=2)

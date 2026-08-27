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
import sys
import threading
import time
import unittest
from unittest import mock

HERE = pathlib.Path(__file__).resolve().parent
GATEWAY = HERE.parent / "gateway.py"

os.environ.setdefault("KELIVO_MCP_TOKEN", "test-token")

spec = importlib.util.spec_from_file_location("gateway", GATEWAY)
gw = importlib.util.module_from_spec(spec)
sys.modules["gateway"] = gw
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
        """A failed prompt triggers a best-effort session/cancel upstream."""
        worker = gw.AcpWorker()
        sent = []

        def fake_rpc(method, params, timeout=0):
            sent.append(method)
            if method == "session/prompt":
                raise gw.GatewayError("ACP timeout: session/prompt")
            return {}

        worker.rpc = fake_rpc
        worker.ensure_started = lambda: None
        with mock.patch.object(gw, "PROMPT_TIMEOUT_SECONDS", 5):
            with self.assertRaises(gw.GatewayError):
                worker.prompt("s1", "task")
        self.assertIn("session/prompt", sent)
        self.assertIn("session/cancel", sent)

    def test_prompt_failure_without_cancel_recycles_worker(self):
        """If cancel is also refused, the wedged worker is terminated."""
        worker = gw.AcpWorker()
        terminated = []
        worker._terminate_process = lambda: terminated.append(True)

        def always_fails(method, params, timeout=0):
            raise gw.GatewayError("nope")

        worker.rpc = always_fails
        worker.ensure_started = lambda: None
        with self.assertRaises(gw.GatewayError):
            worker.prompt("s1", "task")
        self.assertTrue(terminated)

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


if __name__ == "__main__":
    unittest.main(verbosity=2)

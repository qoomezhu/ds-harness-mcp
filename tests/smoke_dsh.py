"""Run both MCP transports against an installed dsh and a loopback Messages fixture."""
import http.client
import http.server
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest

GATEWAY = Path(__file__).resolve().parents[1] / 'gateway.py'


def rpc(i, method, **params):
    frame = {'jsonrpc': '2.0', 'method': method, 'params': params}
    if i is not None:
        frame['id'] = i
    return frame


REQUESTS = [
    rpc(1, 'initialize', protocolVersion='2025-11-25', capabilities={},
        clientInfo={'name': 'smoke', 'version': '1'}),
    rpc(None, 'notifications/initialized'),
    rpc(2, 'tools/list'),
    rpc(3, 'tools/call', name='dsh_ping', arguments={}),
    rpc(4, 'tools/call', name='dsh_prompt', arguments={'task': 'turn-one'}),
    rpc(5, 'tools/call', name='dsh_prompt', arguments={'task': 'turn-two'}),
]


class Messages(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        if self.path.split('?')[0] != '/v1/messages':
            self.send_error(404)
            return
        data = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        history = json.dumps(data['messages'], ensure_ascii=False)
        self.server.history.append(history)
        answer = f'答复 {len(self.server.history)}'
        events = [
            dict(type='message_start', message=dict(id='msg_fixture', type='message',
                 role='assistant', model=data['model'], content=[], usage=dict(input_tokens=3, output_tokens=0))),
            dict(type='content_block_start', index=0, content_block=dict(type='text', text='')),
            dict(type='content_block_delta', index=0, delta=dict(type='text_delta', text=answer)),
            dict(type='content_block_stop', index=0),
            dict(type='message_delta', delta=dict(stop_reason='end_turn', stop_sequence=None),
                 usage=dict(output_tokens=3)),
            dict(type='message_stop'),
        ]
        self.send_response(200)
        self.send_header('Content-Type', 'text/event-stream')
        self.end_headers()
        for event in events:
            self.wfile.write(f"event: {event['type']}\ndata: {json.dumps(event)}\n\n".encode())


class DshSmoke(unittest.TestCase):
    def setUp(self):
        self.provider = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Messages)
        self.provider.history = []
        threading.Thread(target=self.provider.serve_forever, daemon=True).start()
        self.addCleanup(self.provider.server_close)
        self.addCleanup(self.provider.shutdown)
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.env = dict(PATH=os.environ['PATH'], HOME=directory.name, DSH_WORKSPACE_ROOT=directory.name,
                        DSH_TELEMETRY_DISABLED='1', DEEPSEEK_API_KEY=secrets.token_hex(16),
                        DSH_BASE_URL=f'http://127.0.0.1:{self.provider.server_port}',
                        DSH_PROMPT_TIMEOUT_SECONDS='30')
        self.assertIsNotNone(shutil.which('dsh'), 'Put the installed dsh on PATH')

    def check_frames(self, frames):
        self.assertEqual([m['id'] for m in frames], [1, 2, 3, 4, 5])
        self.assertEqual(frames[0]['result']['protocolVersion'], '2025-11-25')
        self.assertEqual([t['name'] for t in frames[1]['result']['tools']], ['dsh_ping', 'dsh_prompt'])
        for m in frames[2:]:
            self.assertFalse(m['result'].get('isError'), m['result'])
        self.assertEqual([m['result']['content'][0]['text'] for m in frames[3:]], ['答复 1', '答复 2'])
        history = self.provider.history
        self.assertEqual(len(history), 2)
        self.assertIn('turn-one', history[0])
        for text in ['turn-one', '答复 1', 'turn-two']:
            self.assertIn(text, history[1])

    def test_stdio(self):
        # Use the same user-local defaults as an MCP desktop host, not /srv/agent.
        self.env.pop('DSH_WORKSPACE_ROOT')
        result = subprocess.run([sys.executable, str(GATEWAY), '--stdio'], cwd=self.root, env=self.env,
                                input=''.join(json.dumps(m) + '\n' for m in REQUESTS),
                                stdout=subprocess.PIPE, text=True, timeout=120, check=True)
        self.check_frames([json.loads(line) for line in result.stdout.splitlines()])

    def test_http(self):
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
        self.env.update(LISTEN_PORT=str(port), KELIVO_MCP_TOKEN=secrets.token_hex(24))
        proc = subprocess.Popen([sys.executable, str(GATEWAY)], cwd=self.root, env=self.env)
        headers = {'Content-Type': 'application/json'}

        def send(method, body=None, expected=200):
            conn = http.client.HTTPConnection('127.0.0.1', port, timeout=100)
            try:
                conn.request(method, '/mcp', body=json.dumps(body) if body else None, headers=headers)
                response = conn.getresponse()
                self.assertEqual(response.status, expected)
                if response.getheader('MCP-Session-Id'):
                    headers['MCP-Session-Id'] = response.getheader('MCP-Session-Id')
                return response.read()
            finally:
                conn.close()

        try:
            deadline = time.monotonic() + 10
            while True:
                try:
                    send('POST', REQUESTS[0], 401)
                    break
                except ConnectionRefusedError:
                    if proc.poll() is not None or time.monotonic() > deadline:
                        raise
                    threading.Event().wait(0.05)
            headers['Authorization'] = 'Bearer ' + self.env['KELIVO_MCP_TOKEN']
            frames = []
            for request in REQUESTS:
                data = send('POST', request, 200 if 'id' in request else 202)
                if data:
                    frames.append(json.loads(data))
            self.check_frames(frames)
            send('DELETE', expected=204)
            send('DELETE', expected=404)
        finally:
            proc.terminate()
            proc.wait(timeout=15)
        self.assertEqual(proc.returncode, 0)


if __name__ == '__main__':
    unittest.main(verbosity=2)

"""标准库实现的 mock OpenAI 兼容上游（含 SSE 流式），用于端到端联调。

python tools/mock_upstream.py [port]
"""
from __future__ import annotations

import json
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 9099
# 按渠道名的负载状态：name -> queue（0=空闲）
LOAD_STATE: dict[str, int] = {}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):  # 静默
        pass

    def _json(self, obj, code=200):
        data = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/v1/models":
            self._json({"object": "list", "data": [{"id": "mock-model"}]})
        elif self.path.startswith("/load"):
            # 负载探测：/load?name=X[&busy=1]，busy=1 置忙，否则读当前状态
            from urllib.parse import parse_qs, urlparse
            q = parse_qs(urlparse(self.path).query)
            name = q.get("name", ["default"])[0]
            if "busy" in q:
                LOAD_STATE[name] = int(q["busy"][0])
            queue = LOAD_STATE.get(name, 0)
            self._json({"queue": queue, "running": 1 if queue else 0})
        else:
            self._json({"error": "not found"}, 404)

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        body = json.loads(self.rfile.read(length) or b"{}")
        if self.path == "/v1/chat/completions":
            if body.get("stream"):
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                chunks = [
                    {"choices": [{"delta": {"role": "assistant", "content": ""},
                                  "index": 0, "finish_reason": None}]},
                    {"choices": [{"delta": {"content": "Hel"}, "index": 0,
                                  "finish_reason": None}]},
                    {"choices": [{"delta": {"content": "lo!"}, "index": 0,
                                  "finish_reason": None}]},
                    {"choices": [{"delta": {}, "index": 0, "finish_reason": "stop"}],
                     "usage": {"prompt_tokens": 3, "completion_tokens": 2,
                               "total_tokens": 5}},
                ]
                for c in chunks:
                    self.wfile.write(f"data: {json.dumps(c)}\n\n".encode())
                    self.wfile.flush()
                    time.sleep(0.02)
                self.wfile.write(b"data: [DONE]\n\n")
                self.wfile.flush()
            else:
                self._json({
                    "id": "c1", "object": "chat.completion", "created": 1,
                    "model": "mock",
                    "choices": [{"index": 0,
                                 "message": {"role": "assistant", "content": "Hello!"},
                                 "finish_reason": "stop"}],
                    "usage": {"prompt_tokens": 3, "completion_tokens": 2,
                              "total_tokens": 5}})
        elif self.path == "/v1/embeddings":
            self._json({"data": [{"embedding": [0.1, 0.2, 0.3], "index": 0}],
                        "model": "mock", "usage": {"prompt_tokens": 1, "total_tokens": 1}})
        else:
            self._json({"error": "not found"}, 404)


if __name__ == "__main__":
    print(f"mock upstream on http://127.0.0.1:{PORT}", flush=True)
    ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()

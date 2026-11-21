#!/usr/bin/env python3
"""Local, unauthenticated pricing-service mock for resilience demonstrations."""

import argparse
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


state = {"mode": "ok", "calls": 0, "active": 0, "max_active": 0}
lock = threading.Lock()


class MockServer(ThreadingHTTPServer):
    request_queue_size = 128


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        slow = False
        with lock:
            if self.path.startswith("/__mode/"):
                mode = self.path.removeprefix("/__mode/")
                if mode not in ("ok", "flaky", "down", "notfound", "slow"):
                    status, body = 400, {"error": "unknown mode"}
                else:
                    state.update(mode=mode, calls=0, max_active=state["active"])
                    status, body = 200, dict(state)
            elif self.path == "/__stats":
                status, body = 200, dict(state)
            elif self.path.startswith("/prices/"):
                state["calls"] += 1
                mode, calls = state["mode"], state["calls"]
                if mode == "slow":
                    slow = True
                    state["active"] += 1
                    state["max_active"] = max(state["max_active"], state["active"])
                if mode == "down" or (mode == "flaky" and calls == 1):
                    status, body = 503, {"error": "temporarily unavailable"}
                elif mode == "notfound":
                    status, body = 404, {"error": "unknown CUSIP"}
                else:
                    status, body = 200, {
                        "cusip": self.path.removeprefix("/prices/"),
                        "price": 101.25,
                        "asOf": "2026-01-01T00:00:00Z",
                    }
            else:
                status, body = 404, {"error": "unknown route"}

        if slow:
            try:
                time.sleep(1.5)
            finally:
                with lock:
                    state["active"] -= 1

        payload = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8081)
    args = parser.parse_args()
    server = MockServer((args.host, args.port), Handler)
    print(f"Pricing mock listening on {args.host}:{args.port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()

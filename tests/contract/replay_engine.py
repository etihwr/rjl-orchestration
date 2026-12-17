# Copyright 2026 RJL Solutions LLC
# SPDX-License-Identifier: Apache-2.0
"""A local replay of the run API, for the contract tests when the engine's own test server is not available.

It serves the exchanges recorded in run-api-v1.json (standard library only, on 127.0.0.1). A request is answered by
the first recorded exchange of its scenario that has not been used yet and has the same method, path and request
body (execution facts such as query IDs and timings are not compared). Once every matching exchange has been used,
the last one is served again, as a poll of a finished run would be. Idempotency keys are matched by identity: the
first live key seen takes the place of a recorded key, so the same live key always maps to the same recorded key
and two different live keys never share one. A request with no recorded answer gets a 501 problem that names it.

Bearer tokens are required but not verified: the replay cannot check a signature, so the tests that depend on
token checks run only against the engine.

  python3 tests/contract/replay_engine.py SCENARIO   prints {"url", "token_file", "design_sha256"} and serves
"""
import json
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

FIXTURE = Path(__file__).resolve().parent / "run-api-v1.json"
IGNORED_BODY_FIELDS = ("query_ids", "timings", "counts")
EXAMPLE_TOKEN = "example-header.example-payload.example-signature"


def load(path=FIXTURE):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def _body_key(body):
    if not isinstance(body, dict):
        return body
    return {k: v for k, v in body.items() if k not in IGNORED_BODY_FIELDS}


class ReplayEngine:
    """The parts of the engine test server's interface that the contract tests use. Grants, revocations and outcomes
    were set on the engine when the exchanges were recorded, so here they change nothing."""

    def __init__(self, scenario, fixture=FIXTURE, token_dir=None):
        doc = load(fixture)
        if scenario not in doc["scenarios"]:
            raise KeyError(f"no recorded scenario {scenario!r} in {Path(fixture).name}")
        self.scenario = scenario
        self.exchanges = doc["scenarios"][scenario]
        self.used = [False] * len(self.exchanges)
        self.design = {"sha256": doc["design_sha256"]}
        self.keys = {}  # live idempotency key -> recorded key
        self.requests = []  # (method, path, headers) as received
        self.unmatched = []
        self.grants = {"mwaa-claims": "RG-recorded", "k8s-claims": "RG-recorded"}
        self.outcome = "succeeded"
        self.lock = threading.Lock()
        self.token_dir = Path(token_dir or tempfile.mkdtemp(prefix="rjl-token-"))
        self.token_file = self.token_dir / "token"
        self.token_file.write_text(EXAMPLE_TOKEN)
        self.server = None
        self.url = None

    # the engine test server's set-up calls, recorded rather than performed
    def grant(self, identity, **kw):
        return "RG-recorded"

    def revoke(self, gid):
        pass

    def refresh_token(self, **kw):
        return self.token_file

    # ------------------------------------------------------------------------------------------------ matching
    def _key_fits(self, live, recorded):
        if live is None or recorded is None:
            return live == recorded
        bound = self.keys.get(live)
        if bound is not None:
            return bound == recorded
        return recorded not in self.keys.values()

    def answer(self, method, path, headers, body):
        headers = {k.lower(): v for k, v in headers.items()}
        self.requests.append((method, path, dict(headers)))
        auth = str(headers.get("authorization", ""))
        need = "AWS4-HMAC-SHA256 " if path.startswith("/v1/iam/") else "Bearer "
        if not auth.startswith(need):
            return 401, {"content-type": "application/problem+json"}, {
                "type": "about:blank", "code": "unauthenticated", "title": "Unauthorized", "status": 401}
        try:
            doc = json.loads(body) if body else None
        except ValueError:
            doc = body
        live_key = headers.get("idempotency-key")
        with self.lock:
            fits = [i for i, ex in enumerate(self.exchanges)
                    if ex["request"]["method"] == method and ex["request"]["path"] == path
                    and _body_key(ex["request"]["body"]) == _body_key(doc)
                    and self._key_fits(live_key, ex["request"]["headers"].get("idempotency-key"))]
            if not fits:
                self.unmatched.append((method, path, live_key, doc))
                return 501, {"content-type": "application/problem+json"}, {
                    "type": "about:blank", "code": "not_recorded", "status": 501,
                    "title": f"no recorded exchange for {method} {path} in scenario {self.scenario}"}
            i = next((i for i in fits if not self.used[i]), fits[-1])
            self.used[i] = True
            rec_key = self.exchanges[i]["request"]["headers"].get("idempotency-key")
            if live_key is not None:
                self.keys[live_key] = rec_key
            r = self.exchanges[i]["response"]
            return r["status"], dict(r["headers"]), r["body"]

    # ------------------------------------------------------------------------------------------------ HTTP
    def start(self):
        eng = self

        class H(BaseHTTPRequestHandler):
            def _do(self):
                n = int(self.headers.get("content-length") or 0)
                body = self.rfile.read(n).decode() if n else None
                status, hdrs, doc = eng.answer(self.command, self.path, dict(self.headers.items()), body)
                raw = json.dumps(doc).encode()
                self.send_response(status)
                for k, v in hdrs.items():
                    self.send_header(k, str(v))
                self.send_header("content-length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            do_GET = do_POST = _do

            def log_message(self, *a):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        return self

    def stop(self):
        if self.server:
            self.server.shutdown()
            self.server.server_close()
            self.server = None

    def __enter__(self):
        return self.start()

    def __exit__(self, *a):
        self.stop()


if __name__ == "__main__":
    e = ReplayEngine(sys.argv[1]).start()
    print(json.dumps({"url": e.url, "token_file": str(e.token_file), "design_sha256": e.design["sha256"]}), flush=True)
    threading.Event().wait()

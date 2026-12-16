# Copyright 2026 RJL Solutions LLC
# SPDX-License-Identifier: Apache-2.0
"""The run API client: start with an idempotency key, wait with backoff, plan, cancel, readiness and attest.

Every refusal raises the catalog's typed exception (errors.py). Retryable answers (run_in_progress, rate_limited,
target_unavailable, audit_unavailable) are retried with backoff inside `start`, `plan` and the reads; the same
idempotency key makes a retried start return the run the first attempt started. No method approves anything: the run
API has no such route.
"""
import hashlib
import json
import random
import re
import time
import urllib.error
import urllib.parse
import urllib.request

from . import __version__
from .auth import NoAuth
from .errors import ApprovalPending, DataCheckFailed, GovernanceRefusal, Retryable, UsageError, error_for

TERMINAL = ("succeeded", "failed", "held", "cancelled", "refused")
_KEY = re.compile(r"[^A-Za-z0-9:._-]")


def idempotency_key(*parts):
    """A key from the tool's own run identity (never the attempt number): letters, digits and : . _ - only, at most
    128 characters (a longer identity is hashed)."""
    raw = ":".join(str(p) for p in parts if p is not None and str(p) != "")
    key = _KEY.sub("_", raw).lstrip(":._-") or "run"
    if len(key) > 128:
        key = key[:80] + "." + hashlib.sha256(raw.encode()).hexdigest()[:40]
    return key


def _urlopen(req, timeout):
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:  # noqa: S310  the engine's https address
            return r.status, dict(r.headers.items()), r.read()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers.items()), e.read()


class Client:
    def __init__(self, base_url, auth, timeout=30, transport=None, sleep=time.sleep, clock=time.monotonic, retries=4):
        u = urllib.parse.urlsplit(base_url)
        local = u.hostname in ("127.0.0.1", "localhost")
        if u.scheme != "https" and not local:
            raise ValueError("the engine address must be https")
        if isinstance(auth, NoAuth) and not local:
            raise ValueError("NoAuth is for a local test engine only")
        self.base, self.auth, self.timeout = base_url.rstrip("/"), auth, timeout
        self.transport, self.sleep, self.clock, self.retries = transport or _urlopen, sleep, clock, retries

    def __repr__(self):
        return f"<rjl_runs.Client {self.base}>"

    # ---------------------------------------------------------------------------------------------- transport
    def _url(self, path):
        return self.base + self.auth.prefix + path.lstrip("/")

    def _call(self, method, path, body=None, key=None, headers=None, query=None, retry=True):
        url = self._url(path) + (("?" + urllib.parse.urlencode({k: v for k, v in query.items() if v is not None}))
                                 if query else "")
        data = json.dumps(body).encode() if body is not None else None
        attempt = 0
        while True:
            h = {"accept": "application/json", "user-agent": f"rjl-runs/{__version__}"}
            if data is not None:
                h["content-type"] = "application/json"
            if key:
                h["idempotency-key"] = key
            h.update(headers or {})
            h.update(self.auth.headers(method, url, data))
            status, rh, raw = self.transport(urllib.request.Request(url, data=data, method=method, headers=h), self.timeout)
            try:
                doc = json.loads(raw or b"{}")
            except ValueError:
                doc = {}
            if status < 300:
                return status, {k.lower(): v for k, v in rh.items()}, doc
            code = doc.get("code") or ("unauthenticated" if status == 401 else "invalid_request" if status < 500
                                       else "target_unavailable")
            err = error_for(code, doc)
            if isinstance(err, Retryable) and retry and attempt < self.retries and code != "run_in_progress":
                wait = _retry_after(rh) or min(60, (2 ** attempt) + random.random())
                self.sleep(wait)
                attempt += 1
                continue
            raise err

    # ---------------------------------------------------------------------------------------------- API
    def start(self, product, environment, design_sha256, run_type="load", target=None, tables=None, window=None,
              executor="engine", mode=None, adapter=None, queue=False, from_plan=None, idempotency_key=None, parent=None):
        if not idempotency_key:
            raise UsageError("invalid_request", {"title": "an idempotency key from the tool's run identity is required"})
        body = {"product": product, "environment": environment, "run_type": run_type, "design_sha256": design_sha256,
                "executor": executor, "queue": bool(queue)}
        for k, v in (("target", target), ("tables", tables), ("window", window), ("mode", mode), ("adapter", adapter),
                     ("from_plan", from_plan)):
            if v:
                body[k] = v
        hdr = {"x-rjl-orchestrator-run": parent} if parent else None
        _, _, doc = self._call("POST", "runs", body, key=idempotency_key, headers=hdr)
        return doc.get("run") or {}

    def get(self, run_id):
        return self._call("GET", f"runs/{urllib.parse.quote(str(run_id), safe='')}")[2]

    def list(self, **query):
        return self._call("GET", "runs", query=query)[2]

    def cancel(self, run_id, idempotency_key):
        return self._call("POST", f"runs/{urllib.parse.quote(str(run_id), safe='')}/cancel", {}, key=idempotency_key)[2].get("run")

    def attest(self, run_id, programs, idempotency_key, query_ids=None, counts=None, timings=None):
        body = {"programs": programs, "query_ids": list(query_ids or []), "counts": dict(counts or {}),
                "timings": dict(timings or {})}
        return self._call("POST", f"runs/{urllib.parse.quote(str(run_id), safe='')}/attestations", body,
                          key=idempotency_key)[2].get("run")

    def lineage(self, run_id):
        return self._call("GET", f"runs/{urllib.parse.quote(str(run_id), safe='')}/lineage")[2]

    def plan(self, product, environment, design_sha256, idempotency_key, run_type="load", target=None, tables=None,
             window=None, executor="engine"):
        body = {"product": product, "environment": environment, "run_type": run_type, "design_sha256": design_sha256,
                "executor": executor}
        for k, v in (("target", target), ("tables", tables), ("window", window)):
            if v:
                body[k] = v
        return self._call("POST", "plans", body, key=idempotency_key)[2]

    def readiness(self, product):
        return self._call("GET", f"products/{urllib.parse.quote(str(product), safe='')}/readiness")[2]

    # ---------------------------------------------------------------------------------------------- waiting
    def wait(self, run_id, timeout=6 * 3600, poll=10, max_poll=120):
        """Polls until the run ends; returns it when it succeeded, else raises the catalog exception."""
        deadline = self.clock() + timeout
        delay = poll
        while True:
            run = self.get(run_id)
            if run.get("state") in TERMINAL:
                return outcome(run)
            if self.clock() + delay > deadline:
                raise Retryable("rate_limited", {"title": "the run did not end before the wait timed out",
                                                 "run_id": run_id}, run)
            self.sleep(delay)
            delay = min(max_poll, delay * 1.5)

    def run(self, *a, wait_timeout=6 * 3600, queue_poll=30, **kw):
        """start, then wait. A queued start (queue=True) is asked again with the same idempotency key until the engine
        has started it; the replay then returns the run."""
        deadline = self.clock() + wait_timeout
        r = self.start(*a, **kw)
        while r.get("state") == "queued" and not r.get("run_id"):
            if self.clock() + queue_poll > deadline:
                raise Retryable("run_in_progress", {"title": "the queued run did not start before the wait timed out"})
            self.sleep(queue_poll)
            r = self.start(*a, **kw)
        if r.get("state") in TERMINAL:
            return outcome(r)
        return self.wait(r["run_id"], max(1, deadline - self.clock()))

    def wait_for_approval(self, product, approval_id=None, timeout=24 * 3600, poll=60):
        """Waits until no grant of this identity is pending for the product (or the named approval is decided)."""
        deadline = self.clock() + timeout
        while True:
            r = self.readiness(product)
            pending = [a for t in r.get("targets") or [] for a in t.get("pending_approval_ids") or []]
            if (approval_id and approval_id not in pending) or (not approval_id and not pending):
                return r
            if self.clock() + poll > deadline:
                raise ApprovalPending("approval_required", {"title": "the approval wait timed out",
                                                            "approval_id": approval_id})
            self.sleep(poll)


def outcome(run):
    """The run itself when it succeeded; otherwise the catalog exception for its code."""
    st = run.get("state")
    if st == "succeeded":
        return run
    code = run.get("code") or ("run_failed" if st in ("failed", "held") else "kill_switch" if st == "refused"
                               else "run_failed")
    if st == "cancelled":
        raise GovernanceRefusal("cancelled", {"title": "the run was cancelled", "run_id": run.get("run_id")}, run)
    err = error_for(code, {"title": code, "run_id": run.get("run_id")}, run)
    if st in ("failed", "held") and not isinstance(err, (GovernanceRefusal, Retryable)):
        err = DataCheckFailed(code, {"title": code, "run_id": run.get("run_id")}, run)
    raise err


def _retry_after(h):
    for k, v in (h or {}).items():
        if k.lower() == "retry-after":
            try:
                return min(300, max(1, int(v)))
            except ValueError:
                return None
    return None

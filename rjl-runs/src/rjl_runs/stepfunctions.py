# Copyright 2026 RJL Solutions LLC
# SPDX-License-Identifier: Apache-2.0
"""A Lambda handler for AWS Step Functions: one task state per call, errors named for the state machine.

Event: {"action": "start" | "get" | "plan", "engine_url": "https://...", "product", "environment", "design_sha256",
        "target", "run_type", "idempotency_key", "run_id"}. Sign-in is the function's own role (SigV4 on /v1/iam/).

Raises an error named from the problem catalog (RJL.DesignNotApproved, RJL.ApprovalRequired, RJL.DataCheckFailed,
RJL.Retryable and so on), so a state machine retries only RJL.Retryable and catches the rest into a Fail state. A
`get` of a run that ended failed, held, cancelled or refused raises the same way; one still running returns it.
"""
import os

from .auth import IamAuth
from .client import TERMINAL, Client, outcome
from .errors import RjlError, catalog

_TYPES = {}


def _error_type(code):
    c = catalog()["codes"].get(code) or {}
    name = c.get("step_functions_error") or "RJL.UsageError"
    if name not in _TYPES:
        _TYPES[name] = type(name, (Exception,), {})  # Lambda reports the class name as the error
    return _TYPES[name]


def named(e):
    t = _error_type(e.code)
    return t(f"{e.code}" + (f" run_id={e.run_id}" if e.run_id else "") + (f" audit_id={e.audit_id}" if e.audit_id else ""))


def handler(event, context=None, client=None):
    c = client or Client(event.get("engine_url") or os.environ["RJL_ENGINE_URL"], IamAuth(), retries=0)
    try:
        act = event.get("action", "start")
        if act == "get":
            run = c.get(event["run_id"])
            if run.get("state") in TERMINAL:
                outcome(run)
            return run
        kw = {k: event.get(k) for k in ("target", "tables", "window")}
        if act == "plan":
            return c.plan(event["product"], event["environment"], event["design_sha256"],
                          idempotency_key=event["idempotency_key"], run_type=event.get("run_type", "load"), **kw)
        return c.start(event["product"], event["environment"], event["design_sha256"],
                       run_type=event.get("run_type", "load"), idempotency_key=event["idempotency_key"], **kw)
    except RjlError as e:
        raise named(e) from None

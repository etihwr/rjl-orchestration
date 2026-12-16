# Copyright 2026 RJL Solutions LLC
# SPDX-License-Identifier: Apache-2.0
"""RjlRunTrigger: waits in the triggerer (no worker slot) until a run ends, or until a pending approval is decided."""
import asyncio
import time

from airflow.triggers.base import BaseTrigger, TriggerEvent

import rjl_runs as R


class RjlRunTrigger(BaseTrigger):
    """Waits for `run_id` to end, or (with `product`) for the approval `approval_id` to be decided.

    Fires one event: {"status": "ended", "run": {...}}, {"status": "approval_decided"}, {"status": "timeout", ...}
    or {"status": "error", "code": ..., "kind": ...}. The run view carries IDs, state, code and counts only.
    """

    def __init__(self, rjl_conn_id, run_id=None, product=None, approval_id=None, poll_interval=30.0, end_by=None):
        super().__init__()
        self.rjl_conn_id, self.run_id, self.product, self.approval_id = rjl_conn_id, run_id, product, approval_id
        self.poll_interval, self.end_by = float(poll_interval), end_by

    def serialize(self):
        return ("rjl.airflow.triggers.rjl.RjlRunTrigger",
                {"rjl_conn_id": self.rjl_conn_id, "run_id": self.run_id, "product": self.product,
                 "approval_id": self.approval_id, "poll_interval": self.poll_interval, "end_by": self.end_by})

    def _client(self):
        from rjl.airflow.hooks.rjl import RjlHook
        return RjlHook(self.rjl_conn_id).get_conn()

    def _check(self, client):
        if self.run_id:
            run = client.get(self.run_id)
            return {"status": "ended", "run": run} if run.get("state") in R.TERMINAL else None
        r = client.readiness(self.product)
        pending = [a for t in r.get("targets") or [] for a in t.get("pending_approval_ids") or []]
        if (self.approval_id and self.approval_id not in pending) or (not self.approval_id and not pending):
            return {"status": "approval_decided", "approval_id": self.approval_id}
        return None

    async def run(self):
        client = await asyncio.to_thread(self._client)
        while True:
            try:
                ev = await asyncio.to_thread(self._check, client)
            except R.Retryable:
                ev = None
            except R.RjlError as e:
                yield TriggerEvent({"status": "error", "code": e.code, "kind": e.kind, "run_id": self.run_id})
                return
            if ev:
                yield TriggerEvent(ev)
                return
            if self.end_by is not None and time.time() + self.poll_interval > self.end_by:
                yield TriggerEvent({"status": "timeout", "run_id": self.run_id, "approval_id": self.approval_id})
                return
            await asyncio.sleep(self.poll_interval)

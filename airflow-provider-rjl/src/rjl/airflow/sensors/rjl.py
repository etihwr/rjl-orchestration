# Copyright 2026 RJL Solutions LLC
# SPDX-License-Identifier: Apache-2.0
"""RjlRunSensor (a run ends) and RjlApprovalSensor (a person decides a pending approval). Both defer by default, so the
wait holds no worker slot. A sensor only reads; nothing here can approve."""
import time

from airflow.exceptions import AirflowException, AirflowFailException

try:  # Airflow 3
    from airflow.sdk import BaseSensorOperator
except ImportError:  # Airflow 2
    from airflow.sensors.base import BaseSensorOperator

import rjl_runs as R

from rjl.airflow.hooks.rjl import RjlHook
from rjl.airflow.operators.rjl import airflow_error
from rjl.airflow.triggers.rjl import RjlRunTrigger


class RjlRunSensor(BaseSensorOperator):
    template_fields = ("run_id",)

    def __init__(self, *, run_id, rjl_conn_id=RjlHook.default_conn_name, deferrable=True, **kwargs):
        super().__init__(**kwargs)
        self.run_id, self.rjl_conn_id, self.deferrable = run_id, rjl_conn_id, deferrable

    def poke(self, context):
        try:
            run = RjlHook(self.rjl_conn_id).get_conn().get(self.run_id)
        except R.Retryable:
            return False
        except R.RjlError as e:
            raise airflow_error(e) from None
        if run.get("state") not in R.TERMINAL:
            return False
        try:
            R.outcome(run)
        except R.RjlError as e:
            raise airflow_error(e) from None
        return True

    def execute(self, context):
        if not self.deferrable:
            return super().execute(context)
        if not self.poke(context):
            self.defer(trigger=RjlRunTrigger(self.rjl_conn_id, run_id=self.run_id, poll_interval=self.poke_interval,
                                             end_by=time.time() + self.timeout),
                       method_name="execute_complete")

    def execute_complete(self, context, event=None):
        ev = event or {}
        if ev.get("status") == "ended":
            try:
                return R.outcome(ev["run"])
            except R.RjlError as e:
                raise airflow_error(e) from None
        if ev.get("status") == "error":
            raise airflow_error(R.error_for(ev.get("code"), {"run_id": ev.get("run_id")}))
        raise AirflowException(f"RJL run {self.run_id}: the wait timed out")


class RjlApprovalSensor(BaseSensorOperator):
    """Waits until the approval `approval_id` (or every approval pending for this orchestrator on `product`) is
    decided. A decision is made by people in the engine, never here."""
    template_fields = ("product", "approval_id")

    def __init__(self, *, product, approval_id=None, rjl_conn_id=RjlHook.default_conn_name, deferrable=True, **kwargs):
        kwargs.setdefault("poke_interval", 300)
        kwargs.setdefault("timeout", 7 * 24 * 3600)
        super().__init__(**kwargs)
        self.product, self.approval_id, self.rjl_conn_id, self.deferrable = product, approval_id, rjl_conn_id, deferrable

    def poke(self, context):
        try:
            r = RjlHook(self.rjl_conn_id).get_conn().readiness(self.product)
        except R.Retryable:
            return False
        except R.RjlError as e:
            raise airflow_error(e) from None
        pending = [a for t in r.get("targets") or [] for a in t.get("pending_approval_ids") or []]
        return (self.approval_id not in pending) if self.approval_id else not pending

    def execute(self, context):
        if not self.deferrable:
            return super().execute(context)
        if not self.poke(context):
            self.defer(trigger=RjlRunTrigger(self.rjl_conn_id, product=self.product, approval_id=self.approval_id,
                                             poll_interval=self.poke_interval, end_by=time.time() + self.timeout),
                       method_name="execute_complete")

    def execute_complete(self, context, event=None):
        ev = event or {}
        if ev.get("status") == "approval_decided":
            return ev.get("approval_id")
        if ev.get("status") == "error":
            raise airflow_error(R.error_for(ev.get("code"), {}))
        raise AirflowFailException(f"RJL approval {self.approval_id or self.product}: not decided before the timeout")

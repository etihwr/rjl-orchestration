# Copyright 2026 RJL Solutions LLC
# SPDX-License-Identifier: Apache-2.0
"""RjlBuildOperator (load runs of a product's approved design) and RjlDeliveryOperator (delivery runs).

The idempotency key is dag_id:task_id:run_id:map_index, so an Airflow retry gets the run the first try started.
A governance, approval, data check or usage code fails the task with AirflowFailException (no retry); a retryable
code raises AirflowException, so the task's own retries apply. The log names the code, the audit ID and a link to
the product page; it never holds a token, a secret or a data value.
"""
import time

from airflow.exceptions import AirflowException, AirflowFailException

try:  # Airflow 3
    from airflow.sdk import BaseOperator
except ImportError:  # Airflow 2
    from airflow.models import BaseOperator

import rjl_runs as R

from rjl.airflow.hooks.rjl import RjlHook
from rjl.airflow.triggers.rjl import RjlRunTrigger


def airflow_error(e, link=None):
    """The Airflow exception for a run API error: only retryable codes are retried."""
    msg = f"RJL {e.kind}: {e.code}"
    title = (e.problem or {}).get("title")
    if title and title != e.code:
        msg += f" ({title})"
    for k in ("run_id", "audit_id", "approval_id"):
        v = getattr(e, k, None)
        if v:
            msg += f" {k}={v}"
    if link:
        msg += f" product page: {link}"
    return AirflowException(msg) if isinstance(e, R.Retryable) else AirflowFailException(msg)


def task_key(context):
    ti = context["ti"]
    mi = getattr(ti, "map_index", -1)
    return R.idempotency_key(ti.dag_id, ti.task_id, ti.run_id, mi if mi is not None else -1)


def parent_header(context):
    """`<namespace>;<job name>;<run id>` of this task's OpenLineage run, so the engine run is its child."""
    try:
        from airflow.providers.openlineage.plugins.macros import (lineage_job_name, lineage_job_namespace,
                                                                  lineage_run_id)
        ti = context["ti"]
        return f"{lineage_job_namespace()};{lineage_job_name(ti)};{lineage_run_id(ti)}"
    except Exception:  # noqa: BLE001  the OpenLineage provider is optional
        return None


class _RjlRunOperator(BaseOperator):
    run_type = "load"
    template_fields = ("product", "environment", "design_sha256", "target", "tables", "window")
    ui_color = "#1f3a5f"
    ui_fgcolor = "#ffffff"

    def __init__(self, *, product, environment, design_sha256, target=None, tables=None, window=None,
                 rjl_conn_id=RjlHook.default_conn_name, deferrable=True, plan_only=False, queue=False,
                 wait_for_approval=False, poll_interval=30.0, run_timeout=6 * 3600, **kwargs):
        super().__init__(**kwargs)
        self.product, self.environment, self.design_sha256 = product, environment, design_sha256
        self.target, self.tables, self.window = target, tables, window
        self.rjl_conn_id, self.deferrable, self.plan_only, self.queue = rjl_conn_id, deferrable, plan_only, queue
        self.wait_for_approval, self.poll_interval, self.run_timeout = wait_for_approval, poll_interval, run_timeout
        self._run = None

    def _rt(self):
        return "backfill" if self.window else self.run_type

    def _hook(self):
        return RjlHook(self.rjl_conn_id)

    def execute(self, context):
        hook = self._hook()
        c = hook.get_conn()
        key = task_key(context)
        try:
            if self.plan_only:
                plan = c.plan(self.product, self.environment, self.design_sha256, idempotency_key=key + ":plan",
                              run_type=self._rt(), target=self.target, tables=self.tables, window=self.window)
                self.log.info("RJL plan %s: nothing was started", plan.get("plan_id"))
                return plan
            run = c.start(self.product, self.environment, self.design_sha256, run_type=self._rt(), target=self.target,
                          tables=self.tables, window=self.window, queue=self.queue, idempotency_key=key,
                          parent=parent_header(context))
        except R.ApprovalPending as e:
            if self.wait_for_approval and self.deferrable:
                self.log.info("RJL approval %s is pending; waiting in the triggerer", e.approval_id)
                self.defer(trigger=RjlRunTrigger(self.rjl_conn_id, product=self.product, approval_id=e.approval_id,
                                                 poll_interval=max(60.0, self.poll_interval),
                                                 end_by=time.time() + 24 * 3600),
                           method_name="execute_after_approval")
            raise airflow_error(e, hook.product_page(self.product)) from None
        except R.RjlError as e:
            raise airflow_error(e, hook.product_page(self.product)) from None
        return self._follow(hook, c, run, key, context)

    def execute_after_approval(self, context, event=None):
        if (event or {}).get("status") != "approval_decided":
            raise AirflowFailException(f"RJL approval: {(event or {}).get('status')}; no run was started")
        return self.execute(context)

    def _follow(self, hook, c, run, key, context):
        while run.get("state") == "queued" and not run.get("run_id"):
            time.sleep(min(self.poll_interval, 30))
            try:
                run = c.start(self.product, self.environment, self.design_sha256, run_type=self._rt(),
                              target=self.target, tables=self.tables, window=self.window, queue=True,
                              idempotency_key=key)
            except R.RjlError as e:
                raise airflow_error(e, hook.product_page(self.product)) from None
        self.log.info("RJL run %s %s", run.get("run_id"), run.get("state"))
        context["ti"].xcom_push(key="rjl_run_id", value=run.get("run_id"))
        if run.get("state") in R.TERMINAL:
            return self._done(hook, run)
        if self.deferrable:
            self.defer(trigger=RjlRunTrigger(self.rjl_conn_id, run_id=run["run_id"], poll_interval=self.poll_interval,
                                             end_by=time.time() + self.run_timeout),
                       method_name="execute_complete")
        try:
            return self._done(hook, c.wait(run["run_id"], self.run_timeout, poll=self.poll_interval))
        except R.RjlError as e:
            raise airflow_error(e, hook.product_page(self.product)) from None

    def execute_complete(self, context, event=None):
        hook = self._hook()
        ev = event or {}
        if ev.get("status") == "ended":
            return self._done(hook, ev["run"])
        if ev.get("status") == "error":
            raise airflow_error(R.error_for(ev.get("code"), {"run_id": ev.get("run_id")}), hook.product_page(self.product))
        raise AirflowException(f"RJL run {ev.get('run_id')}: the wait timed out; the run continues in the engine")

    def _done(self, hook, run):
        self._run = run
        try:
            R.outcome(run)
        except R.RjlError as e:
            raise airflow_error(e, hook.product_page(self.product)) from None
        self.log.info("RJL run %s succeeded: %s", run.get("run_id"), run.get("counts"))
        return run

    def on_kill(self):
        run_id = (self._run or {}).get("run_id")
        if run_id:
            try:
                self._hook().get_conn().cancel(run_id, idempotency_key=R.idempotency_key("cancel", run_id))
            except Exception:  # noqa: BLE001
                self.log.warning("RJL cancel of %s was not accepted", run_id)

    def get_openlineage_facets_on_complete(self, task_instance):
        """The engine run's inputs and outputs (OpenLineage), when the OpenLineage provider is installed."""
        try:
            from airflow.providers.openlineage.extractors import OperatorLineage
            try:
                from openlineage.client.event_v2 import Dataset
            except ImportError:
                from openlineage.client.run import Dataset
        except ImportError:
            return None
        run_id = task_instance.xcom_pull(task_ids=task_instance.task_id, key="rjl_run_id")
        if not run_id:
            return OperatorLineage()
        try:
            events = self._hook().get_conn().lineage(run_id).get("events") or []
        except Exception:  # noqa: BLE001  lineage never fails the task
            return OperatorLineage()
        last = events[-1] if events else {}
        ds = lambda xs: [Dataset(namespace=x["namespace"], name=x["name"]) for x in xs or []]  # noqa: E731
        return OperatorLineage(inputs=ds(last.get("inputs")), outputs=ds(last.get("outputs")),
                               run_facets={}, job_facets={})


class RjlBuildOperator(_RjlRunOperator):
    """Load runs of the product's approved design (backfill when a window is given)."""
    run_type = "load"


class RjlDeliveryOperator(_RjlRunOperator):
    """Delivery runs of the product's approved design to a delivery target."""
    run_type = "delivery"

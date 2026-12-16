# Copyright 2026 RJL Solutions LLC
# SPDX-License-Identifier: Apache-2.0
"""Example: the nightly load of the claims product's approved design, then a delivery run.

The design sha256 pins the approved version this DAG was written for; when the design changes, the engine refuses
the run (design_changed) until the DAG is updated, and the task fails without retry. Waits are deferred, so no
worker slot is held. Connection rjl_default: {"conn_type": "rjl", "host": "https://engine.example.com",
"extra": {"auth": "iam"}} on Amazon MWAA.
"""
import os
from datetime import datetime, timedelta

from rjl.airflow.operators.rjl import RjlBuildOperator
from rjl.airflow.sensors.rjl import RjlRunSensor

try:
    from airflow.sdk import DAG
except ImportError:
    from airflow import DAG

DESIGN = os.environ.get("RJL_CLAIMS_DESIGN_SHA256", "replace-with-the-approved-design-sha256")

with DAG("rjl_claims_nightly", start_date=datetime(2026, 12, 1), schedule=None, catchup=False,
         default_args={"retries": 2, "retry_delay": timedelta(minutes=5)}, tags=["rjl"]) as dag:
    plan = RjlBuildOperator(task_id="plan", product="claims", environment=os.environ.get("RJL_ENVIRONMENT", "prod"),
                            design_sha256=DESIGN, target="claims-snowflake", plan_only=True)
    load = RjlBuildOperator(task_id="load", product="claims", environment=os.environ.get("RJL_ENVIRONMENT", "prod"),
                            design_sha256=DESIGN, target="claims-snowflake", poll_interval=float(
                                os.environ.get("RJL_POLL_SECONDS", "30")))
    check = RjlRunSensor(task_id="check", run_id="{{ ti.xcom_pull(task_ids='load', key='rjl_run_id') }}",
                         poke_interval=float(os.environ.get("RJL_POLL_SECONDS", "30")), timeout=3600)
    plan >> load >> check

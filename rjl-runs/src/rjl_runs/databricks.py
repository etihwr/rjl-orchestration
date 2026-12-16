# Copyright 2026 RJL Solutions LLC
# SPDX-License-Identifier: Apache-2.0
"""Entry points for Databricks Workflows (python_wheel_task).

  rjl_runs.databricks:main           the engine executes (the same arguments as `rjl-runs run`); the task's exit code
                                     follows the CLI, so a job retry policy can skip governance refusals
  rjl_runs.databricks:run_programs   the job runs the approved programs on a SQL warehouse (databricks-sql-connector,
                                     DATABRICKS_HOST, DATABRICKS_HTTP_PATH; the token from a secret scope through
                                     DATABRICKS_TOKEN), then attests; the engine reconciles

Sign-in: on AWS the compute's instance profile (RJL_AUTH=iam); elsewhere client credentials with the secret file from
a secret scope. The engine run is parented to the job run through X-RJL-Orchestrator-Run when DATABRICKS_JOB_RUN_ID
is set (namespace "databricks", job name from DATABRICKS_JOB_NAME).
"""
import argparse
import os
import sys

from . import cli
from .client import Client, idempotency_key
from .errors import RjlError


def _identity():
    run = os.environ.get("DATABRICKS_JOB_RUN_ID") or os.environ.get("RJL_RUN_IDENTITY")
    task = os.environ.get("DATABRICKS_TASK_KEY", "task")
    return f"dbx:{run}:{task}" if run else None


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    ident = _identity()
    if os.environ.get("DATABRICKS_JOB_RUN_ID") and not os.environ.get("RJL_PARENT_RUN"):
        job = idempotency_key(os.environ.get("DATABRICKS_JOB_NAME", "job"), os.environ.get("DATABRICKS_TASK_KEY"))
        os.environ["RJL_PARENT_RUN"] = f"databricks;{job};{os.environ['DATABRICKS_JOB_RUN_ID']}"
    if ident and "--key" not in argv and argv and argv[0] in ("run", "start"):
        argv += ["--key", idempotency_key(ident)]
    sys.exit(cli.main(argv))


def run_programs(argv=None):
    from .runner import open_programs, run_programs as _run
    p = argparse.ArgumentParser(prog="rjl-runs-databricks-programs")
    for k in ("--product", "--environment", "--design-sha256", "--target"):
        p.add_argument(k, required=k != "--target")
    p.add_argument("--engine", default=os.environ.get("RJL_ENGINE_URL"))
    p.add_argument("--key", help="the job run identity, for example {{job.id}}:{{job.run_id}}:{{task.name}}")
    a = p.parse_args(sys.argv[1:] if argv is None else argv)
    try:
        from databricks import sql as dbsql  # databricks-sql-connector, installed on the job's compute
        c = Client(a.engine, cli.auth_from_env())
        key = idempotency_key(a.key or _identity() or "", "programs")
        if key == "programs":
            raise RjlError("invalid_request", {"title": "give --key from the job run identity"})
        run = open_programs(c, a.product, a.environment, a.design_sha256, key, adapter="databricks", target=a.target)
        with dbsql.connect(server_hostname=os.environ["DATABRICKS_HOST"], http_path=os.environ["DATABRICKS_HTTP_PATH"],
                           access_token=os.environ["DATABRICKS_TOKEN"]) as conn:
            def execute(statements):
                ids = []
                with conn.cursor() as cur:
                    for s in statements:
                        cur.execute(s)
                        ids.append(getattr(cur, "query_id", None) or "")
                return [i for i in ids if i]
            _run(c, run, execute)
        sys.exit(0)
    except RjlError as e:
        sys.stderr.write(f"rjl-runs: {e}\n")
        sys.exit(e.exit_code)

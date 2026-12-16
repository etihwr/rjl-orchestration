# Copyright 2026 RJL Solutions LLC
# SPDX-License-Identifier: Apache-2.0
"""rjl-runs: start, wait for, plan, cancel and attest governed runs from any scheduler.

Exit codes: 0 succeeded; 10 a governance refusal (do not rerun); 11 an approval is needed; 20 a data check failed;
30 retryable; 40 a usage or sign-in error. The output is JSON on stdout; messages go to stderr. No token, secret or
data value is ever printed.

Sign-in (RJL_AUTH, default iam):
  iam                 the role the process runs as (needs botocore)
  oidc-file           RJL_TOKEN_FILE, a workload identity token file
  oidc-env            RJL_TOKEN_ENV, the name of a variable holding the token
  github              GitHub Actions' token for RJL_AUDIENCE
  gcp                 the Google metadata server's ID token for RJL_AUDIENCE
  client-credentials  RJL_TOKEN_URL, RJL_CLIENT_ID and RJL_CLIENT_SECRET_FILE (a file your vault mounts)
"""
import argparse
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

from . import __version__
from .auth import ClientCredentialsAuth, IamAuth, NoAuth, OidcAuth
from .client import Client, idempotency_key, outcome
from .errors import RjlError, UsageError


def auth_from_env(env=None):
    env = os.environ if env is None else env
    kind = env.get("RJL_AUTH", "iam")
    if kind == "iam":
        return IamAuth(env.get("RJL_REGION"))
    if kind == "oidc-file":
        return OidcAuth.from_file(_need(env, "RJL_TOKEN_FILE"))
    if kind == "oidc-env":
        return OidcAuth.from_env(_need(env, "RJL_TOKEN_ENV"))
    if kind == "github":
        return OidcAuth.github_actions(_need(env, "RJL_AUDIENCE"))
    if kind == "gcp":
        return OidcAuth.google_metadata(_need(env, "RJL_AUDIENCE"))
    if kind == "client-credentials":
        path = _need(env, "RJL_CLIENT_SECRET_FILE")
        return ClientCredentialsAuth(_need(env, "RJL_TOKEN_URL"), _need(env, "RJL_CLIENT_ID"),
                                     lambda: Path(path).read_text(encoding="utf-8").strip(),
                                     resource_server=env.get("RJL_RESOURCE_SERVER"))
    if kind == "none":
        return NoAuth()
    raise UsageError("invalid_request", {"title": f"unknown RJL_AUTH {kind!r}"})


def _need(env, name):
    v = env.get(name)
    if not v:
        raise UsageError("invalid_request", {"title": f"{name} is not set"})
    return v


def _parser():
    p = argparse.ArgumentParser(prog="rjl-runs", description="Governed runs on the RJL Context Engine (run API v1).")
    p.add_argument("--version", action="version", version=f"rjl-runs {__version__}")
    p.add_argument("--engine", default=os.environ.get("RJL_ENGINE_URL"), help="the engine address (RJL_ENGINE_URL)")
    sub = p.add_subparsers(dest="cmd", required=True)

    def run_args(s):
        s.add_argument("--product", required=True)
        s.add_argument("--environment", required=True)
        s.add_argument("--design-sha256", required=True, help="the approved design version this job was built for")
        s.add_argument("--run-type", default="load", choices=["load", "delivery", "backfill"])
        s.add_argument("--target")
        s.add_argument("--table", action="append", dest="tables")
        s.add_argument("--window-from")
        s.add_argument("--window-to")
        s.add_argument("--key", help="idempotency key; default from RJL_RUN_IDENTITY or the scheduler's run id")
        s.add_argument("--parent", default=os.environ.get("RJL_PARENT_RUN"),
                       help="the scheduler's own run as <namespace>;<job>;<run id> (OpenLineage parent)")

    for name in ("start", "run"):
        s = sub.add_parser(name, help="start a run" + (" and wait for it" if name == "run" else ""))
        run_args(s)
        s.add_argument("--queue", action="store_true", help="queue behind a run in progress instead of refusing")
        s.add_argument("--plan", action="store_true", help="dry run: show the plan, start nothing")
        s.add_argument("--from-plan")
        s.add_argument("--timeout", type=int, default=6 * 3600)
    s = sub.add_parser("plan", help="a dry run")
    run_args(s)
    for name in ("get", "wait", "lineage"):
        s = sub.add_parser(name)
        s.add_argument("run_id")
        if name == "wait":
            s.add_argument("--timeout", type=int, default=6 * 3600)
    s = sub.add_parser("cancel")
    s.add_argument("run_id")
    s.add_argument("--key")
    s = sub.add_parser("list")
    for k in ("product", "environment", "state", "since", "cursor", "limit"):
        s.add_argument("--" + k)
    s = sub.add_parser("readiness")
    s.add_argument("product")
    s = sub.add_parser("dbt", help="a governed dbt run: open the run, run dbt, attest the models")
    dsub = s.add_subparsers(dest="dbt_cmd", required=True)
    for name in ("open", "build"):
        d = dsub.add_parser(name)
        run_args(d)
        d.add_argument("--project-dir", default=".")
        d.add_argument("--adapter", required=True, choices=["snowflake", "databricks", "redshift", "athena"])
        d.add_argument("--timeout", type=int, default=6 * 3600)
        if name == "build":
            d.add_argument("dbt_args", nargs=argparse.REMAINDER, help="passed to dbt build after --")
    return p


def _key(a, *extra):
    if a.key:
        return a.key
    ident = os.environ.get("RJL_RUN_IDENTITY") or os.environ.get("AIRFLOW_CTX_DAG_RUN_ID") \
        or os.environ.get("GITHUB_RUN_ID") and f"gh:{os.environ.get('GITHUB_RUN_ID')}:{os.environ.get('GITHUB_RUN_ATTEMPT', '1')}"
    if not ident:
        raise UsageError("invalid_request", {"title": "give --key or RJL_RUN_IDENTITY (the scheduler's run id, not the attempt)"})
    return idempotency_key(ident, *extra)


def _start_kwargs(a, executor="engine"):
    window = {"from": a.window_from, "to": a.window_to} if getattr(a, "window_from", None) else None
    return dict(product=a.product, environment=a.environment, design_sha256=a.design_sha256, run_type=a.run_type,
                target=a.target, tables=a.tables, window=window, executor=executor)


def model_hashes(project_dir, paths):
    """sha256 of the governed model files as they are on disk in the dbt project (bytes, as the engine hashes them)."""
    root = Path(project_dir).resolve()
    out = []
    for p in sorted(paths):
        f = (root / p).resolve()
        if root not in f.parents:
            raise UsageError("invalid_request", {"title": "a model path left the project directory"})
        out.append({"path": p, "sha256": hashlib.sha256(f.read_bytes()).hexdigest() if f.exists() else "missing"})
    return out


def dbt_open(c, a):
    kw = _start_kwargs(a, executor="external")
    run = c.start(**kw, mode="dbt", adapter=a.adapter, idempotency_key=_key(a, "dbt", a.product, a.environment))
    rid = run["run_id"]
    while True:  # wait for the ticket (the engine prepares it asynchronously)
        cur = c.get(rid)
        if cur.get("ticket") or cur.get("state") in ("failed", "held", "cancelled", "refused", "succeeded"):
            break
        c.sleep(2)
    if not cur.get("ticket"):
        outcome(cur)
    return cur


def dbt_build(c, a, runner=subprocess.run):
    cur = dbt_open(c, a)
    rid, models = cur["run_id"], cur["ticket"].get("models") or {}
    args = [x for x in (a.dbt_args or []) if x != "--"]
    env = dict(os.environ, RJL_RUN_TICKET=rid)
    proc = runner(["dbt", "build", "--project-dir", a.project_dir,
                   "--vars", json.dumps({"rjl_run_ticket": rid, "rjl_run_design_sha256": a.design_sha256}), *args], env=env)
    counts, qids = {}, []
    rr = Path(a.project_dir) / "target" / "run_results.json"
    if rr.exists():
        res = json.loads(rr.read_text()).get("results") or []
        counts["models"] = sum(1 for r in res if r.get("status") == "success")
        qids = [str((r.get("adapter_response") or {}).get("query_id")) for r in res
                if (r.get("adapter_response") or {}).get("query_id")][:200]
    if proc.returncode != 0:
        c.cancel(rid, idempotency_key=idempotency_key("cancel", rid))
        raise RjlError("run_failed", {"title": "dbt build failed; the run was cancelled", "run_id": rid})
    c.attest(rid, model_hashes(a.project_dir, models), idempotency_key=idempotency_key("attest", rid),
             query_ids=qids, counts=counts)
    return c.wait(rid, a.timeout)


def main(argv=None, env=None, out=None, err=None, client=None):
    out, err = out or sys.stdout, err or sys.stderr
    a = _parser().parse_args(argv)
    try:
        if client is None:
            if not a.engine:
                raise UsageError("invalid_request", {"title": "give --engine or RJL_ENGINE_URL"})
            client = Client(a.engine, auth_from_env(env))
        c = client
        if a.cmd in ("start", "run") and a.plan or a.cmd == "plan":
            res = c.plan(**_start_kwargs(a), idempotency_key=_key(a, "plan"))
        elif a.cmd == "start":
            res = c.start(**_start_kwargs(a), queue=a.queue, from_plan=a.from_plan, idempotency_key=_key(a),
                          parent=a.parent)
        elif a.cmd == "run":
            res = c.run(**_start_kwargs(a), queue=a.queue, from_plan=a.from_plan, idempotency_key=_key(a),
                        parent=a.parent, wait_timeout=a.timeout)
        elif a.cmd == "get":
            res = c.get(a.run_id)
        elif a.cmd == "wait":
            res = c.wait(a.run_id, a.timeout)
        elif a.cmd == "lineage":
            res = c.lineage(a.run_id)
        elif a.cmd == "cancel":
            res = c.cancel(a.run_id, idempotency_key=a.key or idempotency_key("cancel", a.run_id))
        elif a.cmd == "list":
            res = c.list(**{k: getattr(a, k) for k in ("product", "environment", "state", "since", "cursor", "limit")})
        elif a.cmd == "readiness":
            res = c.readiness(a.product)
        elif a.cmd == "dbt":
            res = dbt_open(c, a) if a.dbt_cmd == "open" else dbt_build(c, a)
        else:  # pragma: no cover
            raise UsageError("invalid_request")
        out.write(json.dumps(res, indent=2, sort_keys=True) + "\n")
        return 0
    except RjlError as e:
        body = {"code": e.code, "kind": e.kind, "exit_code": e.exit_code}
        for k in ("run_id", "audit_id", "approval_id"):
            v = getattr(e, k, None)
            if v:
                body[k] = v
        out.write(json.dumps(body, sort_keys=True) + "\n")
        err.write(f"rjl-runs: {e}\n")
        return e.exit_code
    except (OSError, RuntimeError, ValueError, TypeError) as e:
        err.write(f"rjl-runs: {type(e).__name__}: {_safe(e)}\n")
        return 40 if not isinstance(e, OSError) else 30


def _safe(e):
    """An exception message without anything that looks like a token (long base64 runs)."""
    import re
    return re.sub(r"[A-Za-z0-9_\-]{40,}(\.[A-Za-z0-9_\-]+)*", "[redacted]", str(e))[:300]


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())


def main_exit():  # the console script
    sys.exit(main())

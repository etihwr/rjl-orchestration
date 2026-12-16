# Copyright 2026 RJL Solutions LLC
# SPDX-License-Identifier: Apache-2.0
"""A client runner for the approved programs (executor "external", mode "programs"): open the run, execute the
ticket's statement groups in order on your own compute, attest, and let the engine reconcile.

`execute(statements)` runs one group (a list of SQL statements, in order, as one unit) and returns the platform's
query or statement IDs. With `local_sql` ({table: [[statement, ...], ...]}), the runner first checks that the SQL it
holds (for example the files in a Databricks bundle) is the approved program text; any difference is attested as
such, and the engine fails the run with programs_changed before anything counts.
"""
import hashlib
import time

from .client import idempotency_key


def _sha(text):
    return hashlib.sha256(text.encode()).hexdigest()


def open_programs(client, product, environment, design_sha256, key, adapter, target=None, poll=2.0, timeout=900,
                  sleep=time.sleep):
    run = client.start(product, environment, design_sha256, target=target, executor="external", mode="programs",
                       adapter=adapter, idempotency_key=key)
    end = time.monotonic() + timeout
    while True:
        cur = client.get(run["run_id"])
        if cur.get("ticket") or cur.get("state") in ("failed", "held", "cancelled", "refused", "succeeded"):
            return cur
        if time.monotonic() > end:
            return cur
        sleep(poll)


def run_programs(client, run, execute, local_sql=None, wait_timeout=6 * 3600):
    """Executes the ticket's groups, attests, and waits for the engine's own reconciliation."""
    from .client import outcome
    t = run.get("ticket") or {}
    if t.get("mode") != "programs":
        return outcome(run)
    attested, qids = [], []
    for p in t.get("programs") or []:
        groups = p.get("groups") or []
        if local_sql is not None:
            mine = local_sql.get(p["table"]) or []
            same = [[_sha(s) for s in g] for g in mine] == [[_sha(s) for s in g] for g in groups]
            if not same:  # never run SQL that differs from the approved program
                attested.append({"table": p["table"], "sha256": "changed:" + _sha(repr(mine))[:56]})
                continue
        for g in groups:
            qids += [str(q) for q in (execute(list(g)) or [])]
        attested.append({"table": p["table"], "sha256": p["sha256"]})
    rid = run["run_id"]
    client.attest(rid, attested, idempotency_key=idempotency_key("attest", rid), query_ids=qids[:200])
    return client.wait(rid, wait_timeout)

# Copyright 2026 RJL Solutions LLC
# SPDX-License-Identifier: Apache-2.0
"""The Step Functions example with a Glue step (examples/step-functions-glue): its structure, error handling and IAM
statements, and a walk through the state machine with the real rjl-runs handler against a stub engine client, so the
Glue job starts only after the engine reports the run succeeded."""
import json
import re
import sys
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "src"))
EXAMPLE = HERE.parent / "examples" / "step-functions-glue"

import rjl_runs as R  # noqa: E402
from rjl_runs import stepfunctions as SF  # noqa: E402

LAMBDA = "arn:aws:states:::lambda:invoke"
GLUE = "arn:aws:states:::glue:startJobRun.sync"


def load(name):
    return json.loads((EXAMPLE / name).read_text())


def path_get(doc, path):
    """A JSONPath of the plain form $.a.b (all this example uses)."""
    cur = doc
    for part in path[2:].split(".") if path != "$" else []:
        cur = cur[part]
    return cur


def path_set(doc, path, value):
    parts = path[2:].split(".")
    out = json.loads(json.dumps(doc))
    cur = out
    for p in parts[:-1]:
        cur = cur.setdefault(p, {})
    cur[parts[-1]] = value
    return out


def resolve(params, data, ctx):
    out = {}
    for k, v in params.items():
        if isinstance(v, dict):
            out[k] = resolve(v, data, ctx)
        elif k.endswith(".$"):
            m = re.match(r"^States\.Format\('\{\}(.*)', \$\$\.Execution\.Name\)$", v)
            out[k[:-2]] = ctx["Execution"]["Name"] + m.group(1) if m else path_get(data, v)
        else:
            out[k] = v
    return out


class StubEngine:
    """Answers start and get as the run API client would: the run is running for `polls` reads, then `end`."""

    def __init__(self, polls=2, end="succeeded", refuse=None):
        self.polls, self.end, self.refuse, self.calls = polls, end, refuse, []

    def start(self, product, environment, design_sha256, run_type="load", idempotency_key=None, **kw):
        self.calls.append(("start", idempotency_key))
        if self.refuse:
            raise _refusal(self.refuse)
        return {"run_id": "RUN-1", "state": "running"}

    def get(self, run_id):
        self.calls.append(("get", run_id))
        self.polls -= 1
        return {"run_id": run_id, "state": "running" if self.polls > 0 else self.end,
                **({"code": "reconciliation_failed"} if self.end == "failed" else {})}


def _refusal(code):
    from rjl_runs.errors import error_for
    return error_for(code, {"title": code})


def run_machine(sm, engine, glue_ok=True, max_steps=100):
    """Walks the state machine: Lambda tasks call the real handler with the stub client; the Glue task is recorded."""
    data, ctx, state, trail, glue = {}, {"Execution": {"Name": "exec-1"}}, sm["StartAt"], [], []
    for _ in range(max_steps):
        st = sm["States"][state]
        trail.append(state)
        t = st["Type"]
        if t in ("Succeed", "Fail"):
            return trail, glue, st
        if t == "Wait":
            state = st["Next"]
            continue
        if t == "Choice":
            state = next((c["Next"] for c in st["Choices"]
                          if path_get(data, c["Variable"]) == c["StringEquals"]), st["Default"])
            continue
        params = resolve(st["Parameters"], data, ctx)
        try:
            if st["Resource"] == LAMBDA:
                result = {"Payload": SF.handler(params["Payload"], client=engine)}
            else:
                glue.append(params)
                if not glue_ok:
                    raise type("States.TaskFailed", (Exception,), {})("job failed")
                result = {"Id": "jr_1", "JobRunState": "SUCCEEDED"}
        except Exception as e:  # noqa: BLE001  as Step Functions: Retry is not modelled, Catch is
            name = type(e).__name__
            catch = next(c for c in st["Catch"] if "States.ALL" in c["ErrorEquals"] or name in c["ErrorEquals"])
            data = path_set(data, catch["ResultPath"], {"Error": name})
            state = catch["Next"]
            continue
        sel = resolve(st["ResultSelector"], result, ctx)
        data = path_set(data, st["ResultPath"], sel)
        state = st["Next"]
    raise AssertionError("the state machine did not end")


class Structure(unittest.TestCase):
    def setUp(self):
        self.sm = load("state-machine.asl.json")

    def test_every_next_exists_and_every_state_is_reached(self):
        states = self.sm["States"]
        nexts = {self.sm["StartAt"]}
        for s in states.values():
            nexts |= {s[k] for k in ("Next", "Default") if k in s}
            nexts |= {c["Next"] for c in s.get("Choices", []) + s.get("Catch", [])}
        self.assertEqual(nexts, set(states))
        self.assertTrue(self.sm["TimeoutSeconds"] > 0)

    def test_the_run_comes_first_and_glue_only_after_succeeded(self):
        st = self.sm["States"]
        self.assertEqual(st[self.sm["StartAt"]]["Resource"], LAMBDA)
        self.assertEqual(st["StartRjlRun"]["Parameters"]["Payload"]["action"], "start")
        self.assertEqual(st["GetRjlRun"]["Parameters"]["Payload"]["action"], "get")
        glue = [k for k, v in st.items() if v.get("Resource") == GLUE]
        self.assertEqual(glue, ["RunGlueJob"])
        into = [(k, c) for k, v in st.items() for c in v.get("Choices", []) if c["Next"] == "RunGlueJob"]
        self.assertEqual(len(into), 1)
        self.assertEqual(into[0][1], {"Variable": "$.rjl.run.state", "StringEquals": "succeeded", "Next": "RunGlueJob"})
        self.assertFalse([k for k, v in st.items() if v.get("Next") == "RunGlueJob" or v.get("Default") == "RunGlueJob"])

    def test_only_retryable_errors_are_retried_and_the_rest_end_in_fail(self):
        st = self.sm["States"]
        codes = {c.get("step_functions_error") for c in R.errors.catalog()["codes"].values()}
        for name, s in st.items():
            if s["Type"] != "Task":
                continue
            retried = {e for r in s.get("Retry", []) for e in r["ErrorEquals"]}
            self.assertFalse((retried & codes) - {"RJL.Retryable"}, name)
            self.assertEqual(st[s["Catch"][0]["Next"]]["Type"], "Fail", name)
            self.assertIn("States.ALL", s["Catch"][0]["ErrorEquals"])

    def test_the_payload_keys_are_the_handlers(self):
        src = (HERE.parent / "src" / "rjl_runs" / "stepfunctions.py").read_text()
        for k in self.sm["States"]["StartRjlRun"]["Parameters"]["Payload"]:
            self.assertIn(f'"{k.replace(".$", "")}"', src)

    def test_iam_statements_name_one_resource_each(self):
        sm_role, fn_role = load("state-machine-role-policy.json"), load("function-role-policy.json")
        actions = {a for s in sm_role["Statement"] for a in ([s["Action"]] if isinstance(s["Action"], str) else s["Action"])}
        self.assertEqual(actions, {"lambda:InvokeFunction", "glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns",
                                   "glue:BatchStopJobRun"})
        for doc in (sm_role, fn_role):
            for s in doc["Statement"]:
                acts = [s["Action"]] if isinstance(s["Action"], str) else s["Action"]
                self.assertFalse([a for a in acts if "*" in a])
                res = [s["Resource"]] if isinstance(s["Resource"], str) else s["Resource"]
                self.assertNotIn("*", res)
        invoke = next(s for s in fn_role["Statement"] if s["Action"] == "execute-api:Invoke")
        self.assertTrue(invoke["Resource"].endswith("/v1/iam/*"))
        text = json.dumps([sm_role, fn_role, self.sm]).lower()
        for word in ("secret", "password", "token", "access_key"):
            self.assertNotIn(word, text)


class Walk(unittest.TestCase):
    def setUp(self):
        self.sm = load("state-machine.asl.json")

    def test_a_succeeded_run_then_the_glue_job(self):
        eng = StubEngine(polls=3)
        trail, glue, end = run_machine(self.sm, eng)
        self.assertEqual(end["Type"], "Succeed")
        self.assertEqual(trail.count("GetRjlRun"), 3)
        self.assertEqual(trail.index("RunGlueJob"), len(trail) - 2)
        self.assertEqual(glue[0]["Arguments"]["--rjl_run_id"], "RUN-1")
        self.assertEqual(eng.calls[0], ("start", "exec-1:load"))

    def test_a_failed_data_check_never_starts_glue(self):
        trail, glue, end = run_machine(self.sm, StubEngine(polls=1, end="failed"))
        self.assertEqual((end["Error"], glue), ("RJL.RunFailed", []))
        self.assertNotIn("RunGlueJob", trail)

    def test_a_refused_start_never_starts_glue(self):
        trail, glue, end = run_machine(self.sm, StubEngine(refuse="run_grant_missing"))
        self.assertEqual((end["Error"], glue), ("RJL.RunNotStarted", []))
        self.assertEqual(trail, ["StartRjlRun", "RjlRunRefused"])

    def test_a_failed_glue_job_is_named(self):
        trail, glue, end = run_machine(self.sm, StubEngine(polls=1), glue_ok=False)
        self.assertEqual(end["Error"], "Glue.JobFailed")
        self.assertEqual(len(glue), 1)


if __name__ == "__main__":
    unittest.main()

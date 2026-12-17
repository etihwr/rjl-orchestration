# Copyright 2026 RJL Solutions LLC
# SPDX-License-Identifier: Apache-2.0
"""rjl-runs against a fake transport, and against the run API on 127.0.0.1: the engine's own test server (the real
handler, authorizer, run grants and executor, with a fake target) where it is available, otherwise a replay of the
exchanges recorded from it (tests/contract/run-api-v1.json)."""
import io
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "src"))
ENGINE_TESTS = HERE.parent.parent.parent / "tests"
CONTRACT = HERE.parent.parent / "tests" / "contract"

import rjl_runs as R  # noqa: E402
from rjl_runs import cli  # noqa: E402

try:
    sys.path.insert(0, str(ENGINE_TESTS))
    from orch_fake_engine import FakeEngine  # noqa: E402
except Exception:  # noqa: BLE001  without the test server the contract tests replay the recorded exchanges
    FakeEngine = None
    sys.path.insert(0, str(CONTRACT))
    from replay_engine import ReplayEngine  # noqa: E402


def needs_engine(reason):
    """For a case the recorded exchanges cannot stand in for."""
    return unittest.skipIf(FakeEngine is None, reason + "; runs only against the engine's test server")


def fast(s):
    time.sleep(min(s, 0.05))


class Transport:
    """Answers from a list of (status, headers, body) and records the requests."""

    def __init__(self, *answers):
        self.answers, self.seen = list(answers), []

    def __call__(self, req, timeout):
        self.seen.append(req)
        st, h, b = self.answers.pop(0)
        return st, h, json.dumps(b).encode()


class Unit(unittest.TestCase):
    def test_idempotency_keys_come_from_the_run_identity(self):
        k = R.idempotency_key("claims_nightly", "load", "scheduled__2026-12-16T00:00:00+00:00", 0)
        self.assertEqual(k, "claims_nightly:load:scheduled__2026-12-16T00:00:00_00:00:0")
        self.assertRegex(R.idempotency_key("x" * 300), r"^[A-Za-z0-9:._-]{1,128}$")
        self.assertNotEqual(R.idempotency_key("x" * 300), R.idempotency_key("x" * 299))
        self.assertEqual(R.idempotency_key("a", None, "", "b"), "a:b")

    def test_every_catalog_code_has_its_typed_exception_and_exit_code(self):
        cat = R.errors.catalog()
        want = {"governance": (R.GovernanceRefusal, 10), "approval": (R.ApprovalPending, 11),
                "data_check": (R.DataCheckFailed, 20), "retryable": (R.Retryable, 30), "usage": (R.UsageError, 40)}
        for code, c in cat["codes"].items():
            e = R.error_for(code, {"title": c["title"]})
            cls, ex = want[c["kind"]]
            self.assertIsInstance(e, cls, code)
            self.assertEqual((e.exit_code, R.exit_code_for(code)), (ex, ex), code)
        self.assertIsInstance(R.error_for("something_new"), R.UsageError, "an unknown code is never retried")

    def test_https_only_and_no_auth_only_on_localhost(self):
        with self.assertRaises(ValueError):
            R.Client("http://engine.example.com", R.OidcAuth(lambda: "t"))
        with self.assertRaises(ValueError):
            R.Client("https://engine.example.com", R.NoAuth())
        with self.assertRaises(TypeError):
            R.ClientCredentialsAuth("https://idp.example.com/oauth2/token", "cid", "a-literal-secret")
        with self.assertRaises(ValueError):
            R.ClientCredentialsAuth("http://idp.example.com/oauth2/token", "cid", lambda: "s")

    def test_retryable_answers_back_off_with_retry_after_and_keep_the_key(self):
        slept = []
        t = Transport((429, {"Retry-After": "7"}, {"code": "rate_limited", "title": "x"}),
                      (503, {}, {"code": "audit_unavailable", "title": "x"}),
                      (202, {}, {"run": {"run_id": "RUN-1", "state": "running"}}))
        c = R.Client("https://engine.example.com", R.OidcAuth(lambda: "tok"), transport=t, sleep=slept.append)
        r = c.start("claims", "test", "a" * 64, idempotency_key="k1")
        self.assertEqual(r["run_id"], "RUN-1")
        self.assertEqual(slept[0], 7)
        self.assertEqual({q.get_header("Idempotency-key") for q in t.seen}, {"k1"})
        self.assertTrue(all(q.full_url == "https://engine.example.com/v1/runs" for q in t.seen))

    def test_governance_and_usage_answers_are_never_retried(self):
        for code, cls in (("run_grant_revoked", R.GovernanceRefusal), ("approval_required", R.ApprovalPending),
                          ("idempotency_key_reused", R.UsageError), ("run_in_progress", R.Retryable)):
            t = Transport((409, {}, {"code": code, "title": "x", "approval_id": "RG-1"}))
            c = R.Client("https://engine.example.com", R.OidcAuth(lambda: "tok"), transport=t, sleep=lambda s: None)
            with self.assertRaises(cls):
                c.start("claims", "test", "a" * 64, idempotency_key="k1")
            self.assertEqual(len(t.seen), 1, code)

    def test_a_start_needs_an_idempotency_key(self):
        c = R.Client("https://engine.example.com", R.OidcAuth(lambda: "tok"), transport=Transport())
        with self.assertRaises(R.UsageError):
            c.start("claims", "test", "a" * 64)

    def test_outcomes(self):
        self.assertEqual(R.outcome({"state": "succeeded", "run_id": "r"})["run_id"], "r")
        with self.assertRaises(R.DataCheckFailed):
            R.outcome({"state": "failed", "code": "reconciliation_failed"})
        with self.assertRaises(R.DataCheckFailed):
            R.outcome({"state": "held", "code": "quality_blocked"})
        with self.assertRaises(R.GovernanceRefusal):
            R.outcome({"state": "refused", "code": "target_drift"})
        with self.assertRaises(R.Retryable):
            R.outcome({"state": "failed", "code": "target_unavailable"})
        with self.assertRaises(R.GovernanceRefusal):
            R.outcome({"state": "cancelled"})

    def test_iam_paths_are_signed_with_sigv4(self):
        try:
            from botocore.credentials import Credentials
        except ImportError:
            self.skipTest("botocore is not installed")
        sess = mock.Mock()
        sess.get_credentials.return_value = Credentials("ASIAEXAMPLEEXAMPLE", "example-not-a-secret", "example-session")
        t = Transport((200, {}, {"product": "claims", "targets": []}))
        c = R.Client("https://engine.example.com", R.IamAuth("us-east-1", session=sess), transport=t)
        c.readiness("claims")
        q = t.seen[0]
        self.assertEqual(q.full_url, "https://engine.example.com/v1/iam/products/claims/readiness")
        self.assertTrue(q.get_header("Authorization").startswith("AWS4-HMAC-SHA256 "))
        self.assertIn("/execute-api/aws4_request", q.get_header("Authorization"))


class ClientCredentials(unittest.TestCase):
    SECRET = "example-client-secret-value-0123456789"

    def opener(self, calls):
        class Resp(io.BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        def op(req, timeout):
            calls.append(req)
            return Resp(json.dumps({"access_token": "at-" + str(len(calls)), "expires_in": 3600}).encode())
        return op

    def test_tokens_are_cached_until_a_minute_before_expiry_and_the_secret_is_read_only_when_needed(self):
        calls, reads, now = [], [], [1000.0]
        auth = R.ClientCredentialsAuth("https://idp.example.com/oauth2/token", "cid",
                                       lambda: reads.append(1) or self.SECRET, resource_server="rjl-runs",
                                       opener=self.opener(calls), clock=lambda: now[0])
        self.assertEqual(auth.headers("GET", "u", None), {"authorization": "Bearer at-1"})
        now[0] += 3000
        self.assertEqual(auth.token(), "at-1")
        now[0] += 541
        self.assertEqual(auth.token(), "at-2")
        self.assertEqual(len(reads), 2)
        self.assertIn(b"scope=rjl-runs%2Fruns.start+rjl-runs%2Fruns.read", calls[0].data)
        self.assertNotIn(self.SECRET, repr(auth))

    def test_a_refused_token_request_never_shows_the_secret(self):
        def op(req, timeout):
            raise OSError("refused " + req.get_header("Authorization"))
        auth = R.ClientCredentialsAuth("https://idp.example.com/oauth2/token", "cid", lambda: self.SECRET, opener=op)
        with self.assertRaises(RuntimeError) as cm:
            auth.token()
        self.assertNotIn("Basic", str(cm.exception))
        self.assertIsNone(cm.exception.__cause__)


class AgainstTheEngine(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("TMPDIR", tempfile.gettempdir())

    def setUp(self):
        if FakeEngine is not None:
            self.e = FakeEngine().start()
        else:
            self.e = ReplayEngine("rjl-runs/" + self._testMethodName).start()
        self.c = R.Client(self.e.url, R.OidcAuth.from_file(self.e.token_file), sleep=fast)
        self.sha = self.e.design["sha256"]

    def tearDown(self):
        self.e.stop()
        self.assertFalse(getattr(self.e, "unmatched", None), "requests with no recorded exchange")

    def start(self, key="claims_nightly:load:r1:0", **kw):
        return self.c.start("claims", "test", self.sha, target="claims-snowflake", idempotency_key=key, **kw)

    def test_start_and_wait_and_the_same_key_returns_the_same_run(self):
        r = self.start()
        again = self.start()
        self.assertEqual(again["run_id"], r["run_id"])
        done = self.c.wait(r["run_id"], timeout=30, poll=0.05)
        self.assertEqual(done["state"], "succeeded")
        self.assertEqual(done["counts"]["merged"], 3)
        with self.assertRaises(R.UsageError) as cm:
            self.c.start("claims", "test", self.sha, target="claims-snowflake", run_type="backfill",
                         window={"from": "2026-12-01", "to": "2026-12-02"}, idempotency_key="claims_nightly:load:r1:0")
        self.assertEqual(cm.exception.code, "idempotency_key_reused")

    def test_run_and_list_and_lineage(self):
        done = self.c.run("claims", "test", self.sha, target="claims-snowflake", idempotency_key="k:run:1")
        self.assertEqual(done["state"], "succeeded")
        listed = self.c.list(product="claims")
        self.assertIn(done["run_id"], [x["run_id"] for x in listed["runs"]])
        lin = self.c.lineage(done["run_id"])
        self.assertTrue(lin["events"])

    def test_another_design_version_is_a_governance_refusal(self):
        with self.assertRaises(R.GovernanceRefusal) as cm:
            self.c.start("claims", "test", "0" * 64, target="claims-snowflake", idempotency_key="k:old")
        self.assertEqual((cm.exception.code, cm.exception.exit_code), ("design_changed", 10))
        self.assertTrue(cm.exception.audit_id)

    def test_a_revoked_grant_refuses_and_a_failed_reconciliation_is_a_data_check(self):
        self.e.revoke(self.e.grants["k8s-claims"])
        with self.assertRaises(R.GovernanceRefusal) as cm:
            self.start(key="k:rev")
        self.assertEqual(cm.exception.code, "run_grant_revoked")
        self.e.outcome = "failed"
        self.e.grants["k8s-claims"] = self.e.grant("k8s-claims")
        with self.assertRaises(R.DataCheckFailed) as cm:
            self.c.run("claims", "test", self.sha, target="claims-snowflake", idempotency_key="k:fail")
        self.assertEqual(cm.exception.code, "reconciliation_failed")

    def test_plan_and_readiness(self):
        p = self.c.plan("claims", "test", self.sha, idempotency_key="k:plan", target="claims-snowflake")
        self.assertTrue(p["plan_id"])
        r = self.c.readiness("claims")
        t = next(x for x in r["targets"] if x["target"] == "claims-snowflake")
        self.assertEqual(t["design"]["state"], "approved")

    @needs_engine("the replay cannot check token signatures, expiry or delegation")
    def test_an_expired_or_delegated_token_is_refused(self):
        self.e.refresh_token(life=-10)
        with self.assertRaises(R.UsageError):
            self.c.readiness("claims")
        self.e.refresh_token(act={"sub": "agent:claims-assistant"})
        with self.assertRaises(R.RjlError) as cm:
            self.c.readiness("claims")
        self.assertEqual(cm.exception.code, "identity_not_allowed")

    def test_the_cli_exit_codes_and_no_token_in_any_output(self):
        env = {"RJL_AUTH": "oidc-file", "RJL_TOKEN_FILE": str(self.e.token_file)}
        token = self.e.token_file.read_text()
        common = ["--engine", self.e.url]
        args = ["--product", "claims", "--environment", "test", "--target", "claims-snowflake"]
        cases = [(["run", *args, "--design-sha256", self.sha, "--key", "cli:1"], 0),
                 (["start", *args, "--design-sha256", "0" * 64, "--key", "cli:2"], 10),
                 (["plan", *args, "--design-sha256", self.sha, "--key", "cli:3"], 0),
                 (["readiness", "claims"], 0),
                 (["get", "RUN-0000000000000000"], 40)]
        for argv, want in cases:
            out, err = io.StringIO(), io.StringIO()
            with mock.patch.dict(os.environ, env):
                with mock.patch.object(R.Client, "__init__", _fast_init):
                    code = cli.main(common + argv, env=env, out=out, err=err)
            self.assertEqual(code, want, (argv, out.getvalue(), err.getvalue()))
            for text in (out.getvalue(), err.getvalue()):
                self.assertNotIn(token, text)
                self.assertNotIn(token.split(".")[1], text)
            json.loads(out.getvalue())
        self.assertTrue(all(h.get("authorization", "").startswith("Bearer ") for _, _, h in self.e.requests))

    @needs_engine("needs the engine's dbt package builder")
    def test_dbt_build_opens_runs_and_attests(self):
        with tempfile.TemporaryDirectory() as d:
            r = self.c.start("claims", "test", self.sha, target="claims-snowflake", executor="external", mode="dbt",
                             adapter="snowflake", idempotency_key="probe")
            models = self.c.get(r["run_id"])["ticket"]["models"]
            self.c.cancel(r["run_id"], idempotency_key="probe-cancel")
            import dbt_package as DBT
            files, _ = DBT.build_files(self.e.gw, "snowflake")
            for p in models:
                f = Path(d) / p
                f.parent.mkdir(parents=True, exist_ok=True)
                f.write_text(files[p])
            ran = []

            def runner(cmd, env):
                ran.append((cmd, env.get("RJL_RUN_TICKET")))
                (Path(d) / "target").mkdir(exist_ok=True)
                (Path(d) / "target" / "run_results.json").write_text(json.dumps({"results": [
                    {"status": "success", "adapter_response": {"query_id": "01b2-0000-1"}}]}))
                return mock.Mock(returncode=0)
            a = cli._parser().parse_args(["dbt", "build", "--product", "claims", "--environment", "test", "--target",
                                          "claims-snowflake", "--design-sha256", self.sha, "--adapter", "snowflake",
                                          "--project-dir", d, "--key", "dbt:1", "--timeout", "30"])
            # the fake engine's reconciliation for dbt counts rows that the fake target does not hold, so the run ends
            # failed on the engine's own check; what matters here is that the attestation matched
            try:
                cli.dbt_build(self.c, a, runner=runner)
            except R.DataCheckFailed as e:
                self.assertEqual(e.code, "reconciliation_failed")
            self.assertEqual(ran[0][0][:2], ["dbt", "build"])
            self.assertTrue(ran[0][1].startswith("RUN-"))
            rec = self.c.get(ran[0][1])
            self.assertNotEqual(rec.get("code"), "programs_changed")

    def test_step_functions_errors_carry_the_catalog_names(self):
        from rjl_runs import stepfunctions as SF
        with self.assertRaises(Exception) as cm:
            SF.handler({"action": "start", "product": "claims", "environment": "test", "design_sha256": "0" * 64,
                        "target": "claims-snowflake", "idempotency_key": "exec-1"}, client=self.c)
        self.assertEqual(type(cm.exception).__name__, "RJL.DesignChanged")
        run = SF.handler({"action": "start", "product": "claims", "environment": "test", "design_sha256": self.sha,
                          "target": "claims-snowflake", "idempotency_key": "exec-2"}, client=self.c)
        for _ in range(100):
            cur = SF.handler({"action": "get", "run_id": run["run_id"]}, client=self.c)
            if cur["state"] == "succeeded":
                break
            time.sleep(0.05)
        self.assertEqual(cur["state"], "succeeded")
        self.e.outcome = "failed"
        run = SF.handler({"action": "start", "product": "claims", "environment": "test", "design_sha256": self.sha,
                          "target": "claims-snowflake", "idempotency_key": "exec-3"}, client=self.c)
        with self.assertRaises(Exception) as cm:
            for _ in range(100):
                SF.handler({"action": "get", "run_id": run["run_id"]}, client=self.c)
                time.sleep(0.05)
        self.assertEqual(type(cm.exception).__name__, "RJL.DataCheckFailed")
        self.assertNotIn("Bearer", str(cm.exception))

    def test_a_client_runner_runs_the_ticket_and_the_engine_decides(self):
        from rjl_runs import runner
        run = runner.open_programs(self.c, "claims", "test", self.sha, "dbx:1:programs", adapter="snowflake",
                                   target="claims-snowflake", poll=0.05, sleep=fast)
        self.assertEqual(run["ticket"]["mode"], "programs", run)
        ran = []
        try:
            done = runner.run_programs(self.c, run, lambda stmts: ran.append(stmts) or ["q-%d" % len(ran)], wait_timeout=30)
            self.assertEqual(done["state"], "succeeded")
        except R.DataCheckFailed as e:  # the fake target holds no rows, so the engine's own reconciliation fails it
            self.assertIn(e.code, ("reconciliation_failed", "run_failed"))
        groups = [g for p in run["ticket"]["programs"] for g in p["groups"]]
        self.assertEqual(ran, groups, "exactly the approved statement groups ran, in order")
        rec = self.c.get(run["run_id"])
        self.assertNotIn(rec["state"], ("running", "reconciling"))
        self.assertNotEqual(rec.get("code"), "programs_changed")

    def test_a_runner_holding_other_sql_is_refused_by_the_engine(self):
        from rjl_runs import runner
        run = runner.open_programs(self.c, "claims", "test", self.sha, "dbx:2:programs", adapter="snowflake",
                                   target="claims-snowflake", poll=0.05, sleep=fast)
        tables = [p["table"] for p in run["ticket"]["programs"]]
        ran = []
        with self.assertRaises(R.RjlError) as cm:
            runner.run_programs(self.c, run, lambda stmts: ran.append(stmts) or [], wait_timeout=30,
                                local_sql={t: [["SELECT 1"]] for t in tables})
        self.assertEqual(cm.exception.code, "programs_changed")
        self.assertFalse(ran, "SQL that differs from the approved program never runs")


def _fast_init(self, base_url, auth, **kw):
    R.Client.__dict__["_orig_init"](self, base_url, auth, sleep=fast)


R.Client._orig_init = R.Client.__init__

if __name__ == "__main__":
    unittest.main()

# Copyright 2026 RJL Solutions LLC
# SPDX-License-Identifier: Apache-2.0
"""airflow-provider-rjl in a local Airflow (2.10 and 3.1 tested) against the run API on 127.0.0.1: the engine's own
test server in a separate process (real handler, authorizer, run grants and executor; a fake target) where it is
available, otherwise a replay of the exchanges recorded from it (tests/contract/run-api-v1.json). Sign-in is a
workload identity token file, as on Kubernetes.

Run from a virtual environment with Apache Airflow installed and AIRFLOW_HOME set to a scratch directory:
    python -m pytest packages/airflow-provider-rjl/tests
"""
import asyncio
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
PKG = HERE.parent
REPO = PKG.parent.parent
sys.path[:0] = [str(PKG / "src"), str(PKG.parent / "rjl-runs" / "src")]
os.environ.setdefault("AIRFLOW_HOME", tempfile.mkdtemp(prefix="airflow-home-"))
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
os.environ.setdefault("AIRFLOW__CORE__UNIT_TEST_MODE", "True")
try:
    from importlib.metadata import version as _v
    if _v("apache-airflow").startswith("2."):
        os.environ.setdefault("AIRFLOW__CORE__EXECUTOR", "SequentialExecutor")  # SQLite in a scratch home
except Exception:  # noqa: BLE001
    pass

import airflow  # noqa: E402
from airflow.exceptions import AirflowException, AirflowFailException, TaskDeferred  # noqa: E402

import rjl_runs as R  # noqa: E402
from rjl.airflow import get_provider_info  # noqa: E402
from rjl.airflow.hooks.rjl import RjlHook  # noqa: E402
from rjl.airflow.operators.rjl import RjlBuildOperator, RjlDeliveryOperator, airflow_error, task_key  # noqa: E402
from rjl.airflow.sensors.rjl import RjlApprovalSensor, RjlRunSensor  # noqa: E402
from rjl.airflow.triggers.rjl import RjlRunTrigger  # noqa: E402

ENGINE_PY = os.environ.get("RJL_ENGINE_PYTHON", shutil.which("python3") or "python3")
FAKE = REPO / "tests" / "orch_fake_engine.py"
CONTRACT = PKG.parent / "tests" / "contract"
AF3 = airflow.__version__.startswith("3.")


class TI:
    def __init__(self, dag_id="claims_nightly", task_id="load", run_id="scheduled__2026-12-16T00:00:00+00:00", map_index=-1):
        self.dag_id, self.task_id, self.run_id, self.map_index = dag_id, task_id, run_id, map_index
        self.xcom = {}

    def xcom_push(self, key, value, **kw):
        self.xcom[key] = value

    def xcom_pull(self, task_ids=None, key=None, **kw):
        return self.xcom.get(key)


def run_trigger(trigger):
    async def first():
        async for ev in trigger.run():
            return ev.payload
    return asyncio.run(first())


class Unit(unittest.TestCase):
    def test_provider_info_and_the_task_key(self):
        info = get_provider_info()
        self.assertEqual(info["connection-types"][0]["connection-type"], "rjl")
        self.assertEqual(task_key({"ti": TI(map_index=3)}), "claims_nightly:load:scheduled__2026-12-16T00:00:00_00:00:3")
        self.assertEqual(task_key({"ti": TI()}), task_key({"ti": TI()}), "a retry has the same key")

    def test_only_retryable_codes_are_retried(self):
        for code in R.errors.catalog()["codes"]:
            e = airflow_error(R.error_for(code, {"title": "t", "audit_id": "a-1"}), "https://engine.example.com/p")
            if R.error_for(code).kind == "retryable":
                self.assertNotIsInstance(e, AirflowFailException, code)
                self.assertIsInstance(e, AirflowException, code)
            else:
                self.assertIsInstance(e, AirflowFailException, code)
            self.assertIn(code, str(e))
            self.assertIn("audit_id=a-1", str(e))
            self.assertIn("product page: https://engine.example.com/p", str(e))

    def test_the_trigger_serializes(self):
        t = RjlRunTrigger("rjl_default", run_id="RUN-1", poll_interval=5, end_by=10.0)
        path, kw = t.serialize()
        self.assertEqual(path, "rjl.airflow.triggers.rjl.RjlRunTrigger")
        self.assertEqual(RjlRunTrigger(**kw).serialize(), (path, kw))

    def test_the_approval_sensor_only_reads(self):
        client = mock.Mock()
        client.readiness.side_effect = [{"targets": [{"pending_approval_ids": ["RG-1"]}]},
                                        {"targets": [{"pending_approval_ids": []}]}]
        s = RjlApprovalSensor(task_id="a", product="claims", approval_id="RG-1", deferrable=False)
        with mock.patch.object(RjlHook, "get_conn", return_value=client):
            self.assertFalse(s.poke({}))
            self.assertTrue(s.poke({}))
        self.assertEqual([c[0] for c in client.method_calls], ["readiness", "readiness"])

    def test_no_route_approves(self):
        text = "".join(p.read_text() for p in (PKG / "src").rglob("*.py"))
        self.assertNotRegex(text, r"rg_decide|/decide|/approve")


class AgainstTheEngine(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.proc = cls.replay = None
        if FAKE.exists():
            cls.proc = subprocess.Popen([ENGINE_PY, str(FAKE)], stdout=subprocess.PIPE, text=True, cwd=str(REPO),
                                        env=dict(os.environ, PYTHONPATH=""))
            cls.info = json.loads(cls.proc.stdout.readline())
        else:  # the recorded exchanges, served in this process
            sys.path.append(str(CONTRACT))  # after the package paths, which the example DAG test passes on
            from replay_engine import ReplayEngine
            cls.replay = ReplayEngine("airflow-provider-rjl").start()
            cls.info = {"url": cls.replay.url, "token_file": str(cls.replay.token_file),
                        "design_sha256": cls.replay.design["sha256"]}
        conn = {"conn_type": "rjl", "host": cls.info["url"],
                "extra": {"auth": "oidc-file", "token_file": cls.info["token_file"]}}
        os.environ["AIRFLOW_CONN_RJL_DEFAULT"] = json.dumps(conn)
        cls.sha = cls.info["design_sha256"]
        if not (Path(os.environ["AIRFLOW_HOME"]) / "airflow.db").exists():
            subprocess.run([sys.executable, "-m", "airflow", "db", "migrate"], check=True, capture_output=True)

    @classmethod
    def tearDownClass(cls):
        if cls.proc:
            cls.proc.terminate()
            cls.proc.wait(10)
            cls.proc.stdout.close()
        if cls.replay:
            cls.replay.stop()
            assert not cls.replay.unmatched, cls.replay.unmatched

    def op(self, **kw):
        return RjlBuildOperator(**dict(dict(task_id="load", product="claims", environment="test", design_sha256=self.sha,
                                            target="claims-snowflake", poll_interval=0.2), **kw))

    def test_a_deferred_run_frees_the_worker_and_a_retry_returns_the_same_run(self):
        ctx = {"ti": TI(run_id=f"manual__{datetime.now(timezone.utc).isoformat()}")}
        op = self.op()
        with self.assertRaises(TaskDeferred) as cm:
            op.execute(ctx)
        trig = cm.exception.trigger
        self.assertIsInstance(trig, RjlRunTrigger)
        self.assertEqual(cm.exception.method_name, "execute_complete")
        rid = ctx["ti"].xcom["rjl_run_id"]
        ev = run_trigger(trig)
        self.assertEqual(ev["status"], "ended")
        done = op.execute_complete(ctx, ev)
        self.assertEqual((done["run_id"], done["state"]), (rid, "succeeded"))
        again = self.op().execute({"ti": ctx["ti"]})  # the retry: same dag_id, task_id, run_id and map index
        self.assertEqual(again["run_id"], rid, "an Airflow retry never starts a second run")

    def test_a_refusal_fails_without_retry_and_plan_only_starts_nothing(self):
        ctx = {"ti": TI(task_id="old", run_id="manual__refusal")}
        with self.assertRaises(AirflowFailException) as cm:
            self.op(task_id="old", design_sha256="0" * 64).execute(ctx)
        self.assertIn("design_changed", str(cm.exception))
        self.assertIn("product page:", str(cm.exception))
        with self.assertRaises(AirflowFailException):
            RjlDeliveryOperator(task_id="d", product="claims", environment="test", design_sha256=self.sha,
                                target="claims-snowflake").execute({"ti": TI(task_id="d", run_id="manual__d")})
        plan = self.op(task_id="p", plan_only=True).execute({"ti": TI(task_id="p", run_id="manual__p")})
        self.assertTrue(plan["plan_id"])

    def test_the_run_sensor(self):
        ctx = {"ti": TI(task_id="s", run_id="manual__sensor")}
        run = self.op(task_id="s", deferrable=False).execute(ctx)
        sensor = RjlRunSensor(task_id="check", run_id=run["run_id"], poke_interval=0.2, timeout=30)
        self.assertTrue(sensor.poke({}))
        facets = self.op(task_id="s").get_openlineage_facets_on_complete(ctx["ti"])
        if not _has_openlineage():
            self.assertIsNone(facets)
        else:  # the engine run's datasets, from GET /v1/runs/{run_id}/lineage
            self.assertTrue(facets.outputs)
            self.assertTrue(all(d.namespace.startswith("rjl://claims") for d in facets.inputs + facets.outputs))

    def test_the_example_dag_runs_end_to_end(self):
        env = {"RJL_CLAIMS_DESIGN_SHA256": self.sha, "RJL_ENVIRONMENT": "test", "RJL_POLL_SECONDS": "0.2"}
        with mock.patch.dict(os.environ, env):
            if AF3:  # Airflow 3 runs only serialized DAGs: parse the example folder into the database first
                subprocess.run([sys.executable, "-m", "airflow", "dags", "reserialize"], check=True, capture_output=True,
                               env=dict(os.environ, AIRFLOW__CORE__DAGS_FOLDER=str(PKG / "example_dags"),
                                        PYTHONPATH=os.pathsep.join(sys.path[:2])))
            import importlib.util
            spec = importlib.util.spec_from_file_location("rjl_claims_nightly", PKG / "example_dags" / "rjl_claims_nightly.py")
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            dr = mod.dag.test()
        states = {ti.task_id: str(getattr(ti.state, "value", ti.state)) for ti in _task_instances(dr)}
        self.assertEqual(states, {"plan": "success", "load": "success", "check": "success"}, states)


def _task_instances(dr):
    try:
        return dr.get_task_instances()
    except Exception:  # noqa: BLE001  Airflow 3 returns a detached run
        from airflow.models import DagRun
        from airflow.utils.session import create_session
        with create_session() as s:
            run = s.query(DagRun).filter(DagRun.dag_id == dr.dag_id, DagRun.run_id == dr.run_id).one()
            return run.get_task_instances(session=s)


def _has_openlineage():
    try:
        import airflow.providers.openlineage  # noqa: F401
        return True
    except ImportError:
        return False


if __name__ == "__main__":
    unittest.main()

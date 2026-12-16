# airflow-provider-rjl

An Apache Airflow provider for governed runs on the RJL Context Engine. Licensed under Apache 2.0. Built to work with
Apache Airflow 2.10 and 3.1, and so with Amazon MWAA, Astronomer and Google Cloud Composer on those lines.

Status: tested in a local Airflow 2.10.5 and 3.1.3 against the engine's own run API on 127.0.0.1 (example DAG end to
end, deferral, retries, refusals, OpenLineage facets with the OpenLineage provider 2.7.3). Not yet run on MWAA,
Astronomer or Composer, or against a deployed engine (unverified).

## Install

    pip install airflow-provider-rjl==0.1.0a1

This also installs `rjl-runs` 0.1.0a1.

## What it adds

| Class | Does |
| --- | --- |
| `RjlHook` | the `rjl` connection: IAM (the MWAA execution role), workload identity (OIDC) or OAuth client credentials |
| `RjlBuildOperator` | a load run of a product's approved design (a backfill when `window` is given) |
| `RjlDeliveryOperator` | a delivery run to a delivery target |
| `RjlRunSensor` | waits for a run to end |
| `RjlApprovalSensor` | waits for a person to decide a pending approval; it only reads |
| `RjlRunTrigger` | the deferrable wait behind all of them: no worker slot is held while a run or an approval is pending |

Nothing here approves anything; the run API has no such route.

- `plan_only=True` gives a dry run: what would run, nothing started.
- The idempotency key is `dag_id:task_id:run_id:map_index`, so an Airflow retry gets the run the first try started.
- Governance, approval, data check and usage codes raise `AirflowFailException` (no retry), with the code, the audit
  ID and a link to the product page in the log. Retryable codes raise `AirflowException`, so the task's retries apply.
- With the OpenLineage provider installed, `get_openlineage_facets_on_complete` reports the engine run's datasets, and
  the engine run is sent the task's OpenLineage run as its parent.

## Connection

    AIRFLOW_CONN_RJL_DEFAULT='{"conn_type": "rjl", "host": "https://engine.example.com", "extra": {"auth": "iam"}}'

| Where | `extra.auth` | Other fields |
| --- | --- | --- |
| Amazon MWAA, Astronomer on AWS | `iam` | `region` (optional) |
| Kubernetes, self-hosted | `oidc-file` | `token_file` (a projected service account token) |
| Cloud Composer | `gcp` | `audience` |
| Other | `client-credentials` | `token_url`; login is the client id; password is the secret, held by Airflow's secrets backend |

The engine's administrator declares the identity (role ARN, or issuer, audience and exact subject, or client id) and
a person requests and another person approves its run grant in the engine before any run starts.

## Example

See `example_dags/rjl_claims_nightly.py`: a plan, the nightly load and a run sensor.

## Tests

    AIRFLOW_HOME=$(mktemp -d) python -m unittest discover -s airflow-provider-rjl/tests

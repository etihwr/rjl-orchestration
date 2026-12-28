# RJL orchestration clients

[![tests](https://github.com/etihwr/rjl-orchestration/actions/workflows/tests.yml/badge.svg)](https://github.com/etihwr/rjl-orchestration/actions/workflows/tests.yml)
[![licence: Apache 2.0](https://img.shields.io/badge/licence-Apache%202.0-blue.svg)](LICENSE)

Run approved RJL data products from the scheduler your data team already uses.

The RJL Context Engine decides whether a run may start: the data product must be the approved version, a named
person must have approved the run, and the run must be inside its agreed window and limits. These open-source clients
let Airflow, Databricks Workflows, AWS Step Functions, dbt and other schedulers ask for a run, wait for it and report
the result. They cannot approve anything; approvals stay with people, in the engine.

Licensed under Apache 2.0 (`LICENSE`). Copyright 2026 RJL Solutions LLC.

## What is here

| Package | What it gives your data team |
| --- | --- |
| [`rjl-runs`](rjl-runs/) | A Python client and command line: start, wait, plan and check runs; helpers for AWS Step Functions and Databricks Workflows; a dbt build wrapper; a Databricks example; a Step Functions example that runs an AWS Glue job after the governed run |
| [`airflow-provider-rjl`](airflow-provider-rjl/) | An Apache Airflow provider: a connection, operators, sensors and a deferrable trigger, with an example nightly job; built to work with Airflow 2.10 and 3.1 |

Neither package contains engine code, business definitions or client data. They call the engine's run API and
nothing else.

## Sign in without stored keys

There is no static API key. A job signs in as the identity it already runs as: an AWS role, a workload identity token
(Kubernetes, GitHub Actions, Google Cloud) or, for schedulers that cannot federate, OAuth client credentials read from
your own vault. Tokens and secrets are never printed.

## Availability

To use these clients with your own RJL Context Engine, contact RJL Solutions at https://rjlsol.com. Both packages are
on PyPI:

    pip install --pre rjl-runs
    pip install airflow-provider-rjl==0.1.0a1

Python 3.9 or newer.

## Tests

    python -m pytest rjl-runs/tests
    AIRFLOW_HOME=$(mktemp -d) python -m unittest discover -s airflow-provider-rjl/tests

The unit tests run anywhere. The contract tests check the clients against the run API. Without the engine they
run against a recorded contract:

- `tests/contract/run-api-v1.json` holds HTTP exchanges recorded from the engine's run API test server: for each
  request, the method, path, idempotency key and JSON body; for each answer, the status, the headers that matter to
  a client (`Content-Type`, `RateLimit`, `RateLimit-Policy`, `Retry-After`, `Location`, `Idempotent-Replayed`) and
  the JSON body.
- `tests/contract/replay_engine.py` serves those exchanges on 127.0.0.1 with the Python standard library. It
  matches each request on method, path and request body, and maps each idempotency key the test sends to one
  recorded key, so a repeated key gets the recorded repeat answer and a reused key with a different body gets the
  recorded refusal. A request with no recorded answer fails the test.
- Run IDs, grant IDs, audit IDs, hashes, SQL text, and table and column names in the recording are fixed example
  values (`example_source.TABLE_A`, `COLUMN_01` and so on). It holds no tokens, signatures or account details.
- The lineage answers for the Airflow scenario's runs are marked `derived`: they repeat the recorded lineage answer
  with each run's ID, because the Airflow OpenLineage provider asks for lineage when a task completes.

Two contract tests run only against the engine and are skipped with the replay: the refusal of expired or delegated
tokens, because the replay cannot check a token signature, and the dbt build, because it needs the engine's dbt
package builder. Where the engine's test server is importable (the maintainers' own checkout), the tests use it
instead of the replay.

The maintainers refresh the recording when the run API changes: they run these same tests against the engine's
test server with every exchange captured, replace IDs, hashes, SQL text and table and column names with example values, and commit the new
`run-api-v1.json` after checking it by hand for anything that is not an example value.

## Contributing

Issues and pull requests are welcome. By contributing you agree that your contribution is licensed under Apache 2.0.
Please do not include credentials, personal data or client data in issues, pull requests or test files.

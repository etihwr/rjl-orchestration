# RJL orchestration clients

Run approved RJL data products from the scheduler your data team already uses.

The RJL Context Engine decides whether a run may start: the data product must be the approved version, a named
person must have approved the run, and the run must be inside its agreed window and limits. These open-source clients
let Airflow, Databricks Workflows, AWS Step Functions, dbt and other schedulers ask for a run, wait for it and report
the result. They cannot approve anything; approvals stay with people, in the engine.

Licensed under Apache 2.0. Copyright 2026 RJL Solutions LLC.

## What is here

| Package | What it gives your data team |
| --- | --- |
| [`rjl-runs`](rjl-runs/) | A Python client and command line: start, wait, plan and check runs; helpers for AWS Step Functions and Databricks Workflows; a dbt build wrapper; a Databricks example |
| [`airflow-provider-rjl`](airflow-provider-rjl/) | An Apache Airflow provider: a connection, operators, sensors and a deferrable trigger, with an example nightly job; built to work with Airflow 2.10 and 3.1 |

Neither package contains engine code, business definitions or client data. They call the engine's run API and
nothing else.

## Sign in without stored keys

There is no static API key. A job signs in as the identity it already runs as: an AWS role, a workload identity token
(Kubernetes, GitHub Actions, Google Cloud) or, for schedulers that cannot federate, OAuth client credentials read from
your own vault. Tokens and secrets are never printed.

## Availability

The run API is in private preview. To use these clients with your own RJL Context Engine, contact RJL Solutions at
https://rjlsol.com. The packages are not yet on PyPI; install from a checkout:

    pip install ./rjl-runs
    pip install ./airflow-provider-rjl

Python 3.9 or newer.

## Tests

    python -m pytest rjl-runs/tests
    AIRFLOW_HOME=$(mktemp -d) python -m unittest discover -s airflow-provider-rjl/tests

The unit tests run anywhere. The contract tests need a run API test server, which is not yet published, and are
skipped without it.

## Contributing

Issues and pull requests are welcome. By contributing you agree that your contribution is licensed under Apache 2.0.
Please do not include credentials, personal data or client data in issues, pull requests or test files.

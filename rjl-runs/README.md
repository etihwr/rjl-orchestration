# rjl-runs

A Python client and command line for governed runs on the RJL Context Engine (run API v1). Licensed under Apache 2.0.

The engine decides whether a run may start: the product's physical design must be the approved version, a person must
have approved a run grant for this orchestrator identity (and a second, independent person must have decided it), the
run must be inside its window and daily limit, and no kill switch may be on. The engine runs the approved SQL in your
own data platform and reconciles the result itself. This client asks, waits and reports. It cannot approve anything:
the run API has no such route.

## Install

On PyPI:

    pip install --pre rjl-runs              # no dependencies
    pip install --pre "rjl-runs[aws]"       # adds botocore for IAM sign-in

Python 3.9 or newer. Built to work with run API v1; a later major version of the API will be a new major version of
this package.

## Sign in

No static API key exists. In order of preference:

| Where the job runs | Sign-in | Class |
| --- | --- | --- |
| Amazon MWAA, Step Functions, Lambda, EC2, Databricks on AWS | the role it runs as (SigV4, `/v1/iam/`) | `IamAuth()` |
| Kubernetes, Astronomer, self-hosted Airflow | a projected service account token | `OidcAuth.from_file(path)` |
| GitHub Actions | the job's OIDC token (`id-token: write`) | `OidcAuth.github_actions(audience)` |
| Cloud Composer, Cloud Run | the service account's ID token | `OidcAuth.google_metadata(audience)` |
| Control-M, Autosys, other schedulers that cannot federate | OAuth client credentials, secret read from your vault | `ClientCredentialsAuth(url, id, secret_reader)` |

The engine's administrator declares each identity (role ARN, or issuer, audience and exact subject, or client id) in
the engine's deploy config. Tokens may live at most 60 minutes. A client secret is passed as a function that reads it
from your vault; it is kept only in memory and never printed.

## Use

```python
import rjl_runs as R

c = R.Client("https://engine.example.com", R.IamAuth())
key = R.idempotency_key("claims_nightly", "load", "scheduled__2026-12-16T00:00:00+00:00")
run = c.run("claims", "prod", design_sha256="241dc64e...", target="claims-snowflake", idempotency_key=key)
```

`run` starts and waits. `start`, `wait`, `get`, `list`, `cancel`, `plan`, `readiness`, `lineage` and `attest` are the
single calls. The idempotency key must come from the scheduler's own run identity (never the attempt number), so a
retried task gets the run the first attempt started.

Every refusal raises a typed exception with the catalog code (`problems.json`):

| Exception | Meaning | CLI exit |
| --- | --- | --- |
| `GovernanceRefusal` | a control refused the run; rerunning will not help | 10 |
| `ApprovalPending` | a person must approve first | 11 |
| `DataCheckFailed` | the engine's reconciliation or quality checks failed | 20 |
| `Retryable` | try again later (the client already retried with backoff) | 30 |
| `UsageError` | the request or the sign-in is wrong | 40 |

## Examples

- [`examples/databricks`](examples/databricks/): Databricks Workflows, the engine executes or the job runs the approved
  programs.
- [`examples/step-functions-glue`](examples/step-functions-glue/): AWS Step Functions starts a governed run through this
  package's handler and, only when the engine reports it succeeded, starts your AWS Glue job. With the IAM policies for
  the state machine and the function.

## Command line

    export RJL_ENGINE_URL=https://engine.example.com RJL_AUTH=oidc-file RJL_TOKEN_FILE=/var/run/secrets/rjl/token
    rjl-runs run --product claims --environment prod --design-sha256 241dc64e... --key "$SCHEDULER_RUN_ID"
    rjl-runs plan ...                  # a dry run: what would run, nothing started
    rjl-runs readiness claims
    rjl-runs dbt build --product claims --environment prod --design-sha256 ... --adapter snowflake -- --select tag:rjl

`rjl-runs dbt build` opens a run, runs `dbt build` with the run ticket, attests the sha256 of the governed model files,
and waits while the engine reconciles. The exported dbt package's run gate refuses to build without a ticket.

Output is JSON on stdout; messages go to stderr. No token, secret or data value is printed.

## Tests

    python -m pytest rjl-runs/tests

The unit tests run anywhere. Without the engine, the contract tests run against a recorded contract; see the
Tests section of the repository README.

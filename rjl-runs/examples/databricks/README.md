# Databricks Workflows example

Two jobs in one Databricks Asset Bundle:

1. **The engine executes.** A `python_wheel_task` runs `rjl-runs-databricks run ...`: it starts the run (the engine
   checks the approved design, the run grant, windows and switches), waits, and exits with the CLI's code: 0 succeeded,
   10 governance refusal, 11 approval needed, 20 data check failed, 30 retryable, 40 usage. A refusal fails the task and
   the job. The idempotency key is the job and job run plus the task name, so a task retry gets the same run. The
   engine run's OpenLineage parent is the job run.
2. **The job runs the approved programs.** `rjl-runs-databricks-programs` opens an external run, reads the ticket (the
   approved statement groups for this run), runs them on the SQL warehouse in order, and attests the program sha256 and
   the statement IDs. The engine then reconciles the target itself and alone decides success. When the job holds its own
   copy of the SQL (`runner.run_programs(..., local_sql=...)`), any difference from the approved text is attested as a
   change and the engine fails the run with `programs_changed` before anything counts.

Sign-in on AWS is the job compute's instance profile (SigV4); declare its role in the engine's `orchestrators` block.
Elsewhere use client credentials with the secret read from a secret scope. No key is ever written in the bundle.

Status: the SDK paths are tested against the engine's run API on a local test server; the bundle itself has not been
deployed to a workspace (unverified), and the SQL warehouse runner has not run against Databricks (unverified).
Databricks compute is billed on the workspace's plan.

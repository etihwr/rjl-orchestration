# AWS Step Functions example: an RJL run, then a Glue job

One state machine that asks the RJL Context Engine for a governed run of an approved data product and, only when the
engine reports that the run succeeded, starts your own AWS Glue job (for example a Spark job that reads the product the
engine just loaded and reconciled, or one that refreshes something downstream).

| File | What it is |
| --- | --- |
| [`state-machine.asl.json`](state-machine.asl.json) | The state machine (Amazon States Language) |
| [`state-machine-role-policy.json`](state-machine-role-policy.json) | The state machine's role: invoke the rjl-runs function, run the one Glue job |
| [`function-role-policy.json`](function-role-policy.json) | The rjl-runs function's role: call the engine's run API as itself, write its own logs |

## How it runs

1. **StartRjlRun.** A Lambda task runs the rjl-runs Step Functions handler (`rjl_runs.stepfunctions.handler`) with
   `action: start`. The engine checks the approved design, the run grant, the run window, the daily limit and the
   switches, then starts the run and runs the approved SQL in your platform. The idempotency key is the execution's
   name plus `:load`, so a retried task gets the run the first attempt started.
2. **WaitForRjlRun, GetRjlRun, RjlRunDone.** Every 30 seconds the handler reads the run (`action: get`). A run that is
   still running goes round again. A run that ended failed, held, cancelled or refused raises an error named from the
   problem catalog (`RJL.DataCheckFailed` and so on).
3. **RunGlueJob.** Only after `succeeded`: `glue:startJobRun.sync` starts your Glue job and waits for it. The RJL run
   ID is passed as `--rjl_run_id`, so the job can record which governed run it followed.
4. Any refusal or failure ends in a Fail state that says whether the RJL run or the Glue job failed. The Glue job never
   starts after a refusal or a failed data check.

Only `RJL.Retryable` (and Lambda's and Glue's own throttling errors) are retried. A governance refusal
(`RJL.DesignChanged`, `RJL.RunGrantMissing`, `RJL.OutsideRunWindow` and the rest) is caught at once: rerunning will not
help, a person has to act in the engine. The execution times out after six hours.

## What RJL decides and what you decide

The engine decides whether its run may start, runs the approved SQL, reconciles the result with its own reads and
seals the run. The Glue job is yours: it runs with your Glue job role, and RJL neither decides nor seals what it does.
If the Glue job reads a product with masked columns or row filters, read it through Lake Formation with your consumer
roles, as for any other reader.

## Set it up

1. Package the handler: `pip install --pre "rjl-runs[aws]" -t package/` and create a Lambda function from that folder
   with the handler `rjl_runs.stepfunctions.handler` and the environment variable `RJL_ENGINE_URL` (or keep
   `engine_url` in the payload). Give it the role in `function-role-policy.json`.
2. Ask the engine's administrator to declare that function's role ARN as an orchestrator identity in the engine's
   `orchestrators` block, and to approve a run grant for it (a person approves and a second, independent person
   decides). The function never holds a key: it signs as its role (SigV4 on `/v1/iam/`).
3. Replace the `<placeholders>` in `state-machine.asl.json`: the function ARN, the engine URL, the product, the
   environment, the approved design's sha256, the delivery target and the Glue job name.
4. Create the state machine with the role in `state-machine-role-policy.json`, and schedule it (EventBridge Scheduler)
   or start it from your own pipeline.

Every IAM statement names one resource: the one function, the one Glue job, the engine's `/v1/iam/` routes and the
function's own log group. There is no wildcard action.

## Costs

Step Functions bills per state transition, Lambda per request and duration, and Glue per DPU-hour of the job, all on
your AWS account. The engine run itself runs in your data platform as for any other run.

## Status

The handler is tested against the engine's run API on a local test server. The state machine is checked by
`rjl-runs/tests/test_example_step_functions_glue.py`: its structure, the error handling, the order of the steps (run
first, then Glue), the IAM statements, and a walk through it against a stub engine. It has not been deployed to an AWS
account (unverified), and no Glue job has run from it.

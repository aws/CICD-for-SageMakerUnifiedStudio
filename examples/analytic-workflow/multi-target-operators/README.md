# Multi-Target Operators Example

One manifest, two stages (`test-group-a`, `test-group-b`) that share the **same
domain, project and storage target directories**. Each stage creates and runs
only its own workflow, using a `workflow.create` bootstrap action filtered by
`workflowName`. Both stages are deployed in one command:

```bash
aws-smus-cicd-cli deploy --manifest examples/analytic-workflow/multi-target-operators/manifest.yaml \
  --targets test-group-a,test-group-b
# equivalent
aws-smus-cicd-cli deploy --manifest examples/analytic-workflow/multi-target-operators/manifest.yaml \
  -t test-group-a -t test-group-b
```

This mirrors a common setup where several teams or groups share one project and
bucket layout, but each group owns a different DAG.

## Layout

```
multi-target-operators/
├── manifest.yaml                     # two stages, same domain/project/storage
├── workflows/
│   ├── group_a_python_workflow.yaml  # PythonOperator -> group_a_task.run
│   └── group_b_bash_workflow.yaml    # BashOperator  -> group_b_task.sh
├── code/
│   ├── python/group_a_task.py        # single .py (no .zip)
│   └── bash/group_b_task.sh          # single .sh
└── app_tests/
    └── test_stage_workflows_ran.py   # per-stage run check + both workflows exist
```

## What it verifies

1. **Every listed target is deployed.** `--targets a,b` (or `-t a -t b`)
   validates all names first, then deploys each target sequentially and stops
   at the first failure. The output ends with
   `Deployment completed successfully for 2 targets: test-group-a, test-group-b`.
2. **The `workflowName` filter scopes operator code to the stage's workflow.**
   Each stage prints `📦 Operator code uploaded for: <its workflow>` and only
   that workflow's code is copied.
3. **Single-file operator code keeps its original filename.** A single `.py` or
   `.sh` `code` file is copied to `operatorFiles/<workflow>-<ts>/<original filename>`,
   so `python_callable: group_a_task.run` imports cleanly and the BashOperator
   can call `/usr/local/airflow/dags/group_b_task.sh` by its exact name.

The app tests run once per stage (`aws-smus-cicd-cli test --targets
test-group-a,test-group-b`). For each stage they check that the stage's own
workflow exists and that its latest run is `SUCCESS`, and that both stages'
workflows exist.

> **Note:** each stage's deploy still uploads the **full storage bundle**
> (`code/` and `workflows/`) to the shared target directories. Stage selection
> controls which workflows are created and run, and which operator code is
> copied for them. It does not control which files are uploaded.

## Running it

From the repository root, with credentials for the test account:

```bash
export TEST_DOMAIN_REGION=<region> AWS_ACCOUNT_ID=<account id>
M=examples/analytic-workflow/multi-target-operators/manifest.yaml

aws-smus-cicd-cli deploy --manifest $M --targets test-group-a,test-group-b --dry-run
aws-smus-cicd-cli deploy --manifest $M --targets test-group-a,test-group-b
aws-smus-cicd-cli test   --manifest $M --targets test-group-a,test-group-b
```

## CI

`.github/workflows/analytic-multi-target-operators.yml` ("Deploy Multi-Target
Operators") calls the reusable `smus-direct-deploy.yml` with
`target: 'test-group-a,test-group-b'`, which passes that list to both
`deploy --targets` and `test --targets`. It runs in the test account only and
has no destroy step, so the workflows stay in place.

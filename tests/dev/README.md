# Dev integration test harness for version3

Test environment: Dev workspace `hilcorp-ops-dev.cloud.databricks.com` (CLI profile `DEV`), config and target schema `bi_test.db_jobctl`, compute "Jayesh Shelat's Cluster" (`0608-022458-88rhs0bf`). See section 1.1 of `docs/version3_fix_plan.md`.

## Files

| File | Deployed as | Purpose |
|---|---|---|
| `deploy_v3.ps1` | — | Uploads `version3/` and the test notebooks to `/Workspace/Users/jshelat@hilcorp.com/dif_version3`. Re-run after every code change. |
| `smoke_v3.py` | `dif_version3/tests/smoke_v3` | Read-only check: module imports from the deployment, config tables readable, secret keys present, HANA reachable. |
| `run_v3_sync.py` | `dif_version3/tests/run_v3_sync` | Runs the real entry-point notebook against the Dev config. **Loads data** into the target tables. |
| `smoke_v3_run.json` | — | One-time run spec for the smoke test. |

## Usage

```powershell
pwsh tests/dev/deploy_v3.ps1
databricks jobs submit --json "@tests/dev/smoke_v3_run.json" --profile DEV
```

The run specs install the HANA JDBC driver from `/Volumes/dev_data_ingestion_framework/config/object_repo/ngdbc.jar` on the cluster, as the Dev sync jobs do.

Imports resolve to the deployed copy because the test notebooks put the deployment root on `sys.path`. A notebook session on an all-purpose cluster caches imported modules, so use one-time job runs (a fresh session each time), or detach and re-attach before re-running interactively.

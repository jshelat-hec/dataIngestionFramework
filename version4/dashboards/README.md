# Run log dashboard (version 4)

`dif_sync_log_dashboard.json` is the AI/BI (Lakeview) dashboard over the run log table `dif_sync_log` (version 4 plan, L1–L11). Its SQL uses the bare table name; the catalog and schema are set when the dashboard is created.

Dev: dashboard `01f1fe1789cc1d50aa64e6c83b6e5dd0`, "DIF run log (version 4, Dev)", in `/Workspace/Users/jshelat@hilcorp.com/dif_version4/dashboards`, warehouse `698745db7da46ba3`, datasets on `bi_test.db_jobctl`. Published without embedded credentials, so viewers need `SELECT` on the log table.

- Overview page: counters (runs, failed runs, failed table syncs, rows inserted); time per table split by phase (load, de-dup, OPTIMIZE, VACUUM, post-sync SQL, other); rows inserted and older copies removed per table; sync minutes per day by table; table-sync and run detail tables (failed rows highlighted).
- Filters page: logged date (UTC), run category, table.

Update the Dev dashboard after a change to the JSON (keep the same id; re-pass the dataset flags; publish again):

```powershell
databricks lakeview update 01f1fe1789cc1d50aa64e6c83b6e5dd0 --dataset-catalog bi_test --dataset-schema db_jobctl --serialized-dashboard (Get-Content version4/dashboards/dif_sync_log_dashboard.json -Raw) --profile DEV
databricks lakeview publish 01f1fe1789cc1d50aa64e6c83b6e5dd0 --warehouse-id 698745db7da46ba3 --profile DEV
```

For production, create it with the production catalog and schema of the log table (`--dataset-catalog`, `--dataset-schema`).

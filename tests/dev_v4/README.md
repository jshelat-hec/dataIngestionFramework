# Dev integration test harness for version4

Test environment: the same as version 3 (Dev workspace `hilcorp-ops-dev.cloud.databricks.com`, CLI profile `DEV`, config and target schema `bi_test.db_jobctl`, cluster `0608-022458-88rhs0bf`). Since item 4.5 (2026-12-21), `bi_test.db_jobctl.source_system` has the version 4 columns, so version 3 no longer runs in Dev (decision L12 in `version4/version4_fix_plan.md`).

| File | Deployed as | Purpose |
|---|---|---|
| `deploy_v4.ps1` | — | Uploads `version4/` and the notebooks below to `/Workspace/Users/jshelat@hilcorp.com/dif_version4`. Re-run after every code change. |
| `test_v4_run_log.py` | `dif_version4/tests/test_v4_run_log` | Run log table: a MISC sync (one run record, one table record per table, log lines, ids, counts, times, clustering, output), the scoped one-year retention, and a run that finds no tables. Removes its own test records. **Loads data** into `tj30` and `tj30t`. |
| `v4_run_log_runs.json` | — | One-time run spec for `test_v4_run_log`. |
| `test_v4_dedup_scope.py`, `v4_dedup_scope_runs.json` | `dif_version4/tests/test_v4_dedup_scope` | Item 4.6: incremental de-dup on a scratch table with a `RELY` primary key (created and dropped), then a `pra_acct_doc` sync with `dedup_scope = 'incremental'` (cutoff, log record, no older copies for keys since the cutoff). **Loads data** into `pra_acct_doc`. |
| `run_v4_full_dedup.py`, `v4_full_dedup_pra_acct_doc_run.json` | `dif_version4/tests/run_v4_full_dedup` | Whole-table de-dup of one table (widget `table`, spec: `pra_acct_doc`) with the deployed code; no load, no run log record. **Deletes** older copies of duplicate keys. |
| `run_v4_sync.py` | `dif_version4/tests/run_v4_sync` | Puts the deployment on `sys.path` and runs the real entry-point notebook with the widget values. **Loads data.** |
| `v4_all_tables_run.json` | — | Run spec: `run_v4_sync` with category `%` and frequency `%` (every active Dev config row), 12-hour timeout. |

```powershell
pwsh tests/dev_v4/deploy_v4.ps1
databricks jobs submit --json "@tests/dev_v4/v4_run_log_runs.json" --no-wait --profile DEV
```

# Dev integration test harness for version3

Test environment: Dev workspace `hilcorp-ops-dev.cloud.databricks.com` (CLI profile `DEV`), config and target schema `bi_test.db_jobctl`, compute "Jayesh Shelat's Cluster" (`0608-022458-88rhs0bf`). See section 1.1 of `docs/version3_fix_plan.md`.

## Files

| File | Deployed as | Purpose |
|---|---|---|
| `deploy_v3.ps1` | — | Uploads `version3/` and the test notebooks to `/Workspace/Users/jshelat@hilcorp.com/dif_version3`. Re-run after every code change. |
| `smoke_v3.py` | `dif_version3/tests/smoke_v3` | Read-only check: module imports from the deployment, config tables readable, secret keys present, HANA reachable. |
| `run_v3_sync.py` | `dif_version3/tests/run_v3_sync` | Runs the real entry-point notebook against the Dev config. **Loads data** into the target tables. |
| `smoke_v3_run.json` | — | One-time run spec for the smoke test. |
| `test_batch1_failures.py`, `batch1_runs.json` | `dif_version3/tests/test_batch1_failures` | Batch 1 error-reporting tests (I9, I10, I1). **Loads data** (MISC). |
| `test_batch2_scratch.py` | `dif_version3/tests/test_batch2_scratch` | De-dup, clustering and housekeeping on scratch tables `zz_dif_dedup_test` and `zz_dif_cluster_test` (created and dropped). No HANA access. |
| `test_batch2_sync_runs.py` | `dif_version3/tests/test_batch2_sync_runs` | Real loads for one category, optionally limited to some tables (widget `tables`), repeated `runs` times; checks housekeeping order, clustering, duplicate keys. **Loads data.** |
| `batch2_runs.json` | — | Run spec: scratch tests, MISC twice, `pra_acc_doc_hdr` twice. Avoids `bseg` (383M rows) and `pra_acct_doc` (15.3B rows). |
| `batch2_bseg_runs.json` | — | Run spec: scratch tests, then `bseg` (ACCT) twice. Large-table de-dup test (I4); about 20 minutes on the Dev cluster. |
| `item4_1_runs.json` | — | Run spec for fix plan item 4.1: scratch tests (includes the `4_1_*` checks), then MISC twice. About 8 minutes. |
| `test_batch5_9_to_5_13.py` | `dif_version3/tests/test_batch5_9_to_5_13` | Items 5.9 (helpers on real Spark), 5.10 (run parameters), 5.13 (duplicate config rows, MISC in memory) and I1 (a `wipeNload` table created from scratch as scratch table `zz_dif_i1_fagl_011zc`, compared with `fagl_011zc`, reloaded, dropped). **Loads data** into the scratch table only. |
| `run_v3_no_widgets.py` | `dif_version3/tests/run_v3_no_widgets` | Item 5.11: runs the entry-point notebook with no widgets. The task is expected to **fail** with "Missing job parameters (widgets) ...". |
| `test_i6_bkpf_post_sync.py` | `dif_version3/tests/test_i6_bkpf_post_sync` | I6 with the real `bkpf` `post_sync_sql`: syncs `bkpf` only, checks the post-sync log lines and the `DELETE` on `bseg`. **Loads data** into `bkpf` and **deletes** `bseg` rows without a header; prints the `RESTORE` statement for `bseg`. |
| `batch5_9_13_runs.json` | — | Run spec: the three notebooks above, in that order (each runs even if the one before failed). |
| `test_acdoca_sync.py`, `acdoca_sync_run.json` | `dif_version3/tests/test_acdoca_sync` | Syncs one table (default `acdoca`, category ACCT) through `sync_sap_data_to_raw`, limited in memory to that table; works when the table does not exist yet. Checks creation, primary key from `post_creation_sql`, read order, filter, row counts, timestamps row and duplicates. Clustering expectations (warning text, resulting clustering, `CLUSTER BY` and `OPTIMIZE FULL` only when the keys change) come from the current `liquid_cluster_expression` and the table's clustering before the sync, so any config value can be tested without changing the spec. **Loads data** into the table and updates its timestamps row. Timeout 4 hours. |
| `test_item3_5_cluster_validation.py`, `item3_5_runs.json` | `dif_version3/tests/test_item3_5_cluster_validation` | Item 3.5 (I17): `liquid_cluster_expression` validation on scratch table `zz_dif_cluster_valid_test` (created and dropped), then a MISC sync with the `tj30` row patched in memory to `MANDT, NOPE`; checks the warning in the log, the parsed summary and the printed CSV. **Loads data** into `tj30` and `tj30t`. |

## Usage

```powershell
pwsh tests/dev/deploy_v3.ps1
databricks jobs submit --json "@tests/dev/smoke_v3_run.json" --profile DEV
```

The run specs install the HANA JDBC driver from `/Volumes/dev_data_ingestion_framework/config/object_repo/ngdbc.jar` on the cluster, as the Dev sync jobs do.

Imports resolve to the deployed copy because the test notebooks put the deployment root on `sys.path`. A notebook session on an all-purpose cluster caches imported modules, so use one-time job runs (a fresh session each time), or detach and re-attach before re-running interactively.

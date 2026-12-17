# Data Ingestion Framework (DIF) - Version 3 Fix Plan

Status: DRAFT, created 2026-12-16. Done (code modified and tested): batch 1; items 2.1, 2.3, 3.1, 3.2, 3.3, 3.4, 4.1, 4.2, 4.3, 5.1–5.8. Next: 5.9–5.13. Skipped: 2.2, 3.5, 5.14. Not yet: 6.1.

This file drives the fixes for the issues in `version3_project_summary.md`. Section numbers in the "Issue" column (for example 3.1) refer to that file. Line numbers refer to `version3/dataIngestionFramework.py` as read on 2026-12-16 and will move as code changes.

## How to use this file

- Work in batches, in order. Batch 1 does not depend on any open decision and can start now.
- Before starting an item that depends on a decision, record the decision in section 2.
- Update the status columns as work completes:
  - **Code modified:** `No` → `Yes (YYYY-MM-DD)` when the change is made.
  - **Tested:** `No` → `Yes (YYYY-MM-DD, test IDs)` when the listed tests pass. `Failed (YYYY-MM-DD)` with a note if they don't.
- Record the commit for each batch in its "Commit" line.
- When an item is both modified and tested, update the issue's **Status** line in `version3_project_summary.md`.

## 1. Setup

| ID | Task | Done | Notes |
|---|---|---|---|
| S1 | Put the workspace under git and commit the current `version3/` as the baseline. | Yes (2026-12-16) | Local repository, branch `main`. Baseline commits: `51b269d` (version2), `782f821` (version3). Remote: https://github.com/jshelat-hec/dataIngestionFramework (`origin`). `_rv.txt` (scratch query output) is not tracked. |
| S2 | Test environment: workspace, catalog and schema for integration tests. | Yes (2026-12-16) | Dev workspace `hilcorp-ops-dev.cloud.databricks.com`, CLI profile `DEV`, catalog.schema `bi_test.db_jobctl` (owner decision). See section 1.1. |
| S3 | Test config: `source_system` and `saphana_source_table` rows for the test tables in section 4.2. | Partly | 7 table rows already exist (section 1.1). Missing scenarios need extra rows or one-off setups (section 1.1, "Gaps"). |
| S4 | Set up a local Python environment with `pytest` and `pyspark` for the unit tests in section 4.1. | No | |
| S5 | Deploy path for the version3 code in Dev, so a test notebook can import it. | Yes (2026-12-16) | Folder `/Workspace/Users/jshelat@hilcorp.com/dif_version3`, compute "Jayesh Shelat's Cluster" (`0608-022458-88rhs0bf`, DBR 19.x, dedicated, Photon), both chosen by the owner. Harness in `tests/dev/` (see its README): `deploy_v3.ps1` uploads the code, test notebooks put the folder on `sys.path`, run specs add the HANA driver `ngdbc.jar` from `/Volumes/dev_data_ingestion_framework/config/object_repo/`. Smoke run `302939987795486` passed: module loaded from the deployment, 7 config rows read, 4 secret keys present, HANA `select 1` OK. The Dev repo `data-engineering` (branch `jms_feature`) holds a version2-based copy and is not used. |
| S6 | Config fixes found in Dev. | Yes (2026-12-16) | `bkpf` had `liquid_cluster_expression = '_ATUO_'` (typo for `_AUTO_`). Version3 treated it as a column name, so `CLUSTER BY` failed and `OPTIMIZE FULL` ran every sync. Owner ran `UPDATE bi_test.db_jobctl.saphana_source_table SET liquid_cluster_expression = '_AUTO_' WHERE target_table = 'bkpf'`; verified by query. |

### 1.1 Dev test environment (read 2026-12-16)

- **Connection:** `databricks ... --profile DEV`, user `jshelat@hilcorp.com`. The `DEFAULT` profile points at the same host but its login has expired.
- **`source_system`:** one row, `saphana` / `s4p`. Target is `bi_test.db_jobctl` (the same schema as the config). Timestamps and logs schema: `bi_test.db_jobctl`. Log bucket: `hilcorp-bi-databricks-logging-dev`. `audit_columns` uses `tgt_column_nullability` correctly for both columns.
- **Secret scope `saphana-s4p`:** keys `user`, `password`, `jdbc_url`, `jdbc_driver_class` exist.
- **`saphana_source_table`:** 7 rows, none suspended, all `IntraDaily`, `batch_size` 1,000,000, no `partition_expression`, no `post_creation_sql`.

| sync_order | Source | Target | Category | Load | Liquid cluster | Adj. min | Computed col | Post-sync SQL | Covers tests |
|---|---|---|---|---|---|---|---|---|---|
| 0 | `BSEG` | `bseg` | ACCT | incremental | none | 1 | No | No | I2, I4 |
| 100 | `BKPF` | `bkpf` | ACCT | incremental | `_AUTO_` (was `_ATUO_`, fixed in S6) | 1 | Yes | Yes | I2, I6 (post-sync part), I7 |
| 100 | `FAGL_011ZC` | `fagl_011zc` | ACCT | wipeNload | `VONKT_BISKT` | 0 | Yes | No | I1, I8 |
| 100 | `/PRA/ACC_DOC_HDR` | `pra_acc_doc_hdr` | PRA | incremental | `MANDT, BUKRS, ACCT_PERIOD, DOC_NO` | 1 | No | No | I2, I8, I12 (special characters) |
| 100 | `/PRA/ACCT_DOC` | `pra_acct_doc` | PRA | incremental | `ACCT_PERIOD, DOC_NO, LINE_NO, BUKRS` | 1 | No | No | I2, I8 |
| 100 | `TJ30` | `tj30` | MISC | wipeNload | `MANDT, STSMA, ESTAT` | 0 | No | No | I1, I8 |
| 100 | `TJ30T` | `tj30t` | MISC | wipeNload | `_AUTO_` | 0 | No | No | I1, I7 |

**`acdoca` row (added by the owner for I6, read 2026-12-17):** `SAPHANADB.ACDOCA` → `acdoca`, category ACCT, IntraDaily, incremental (`TIMESTAMP >= {_tstmp_token1_}`, `select max(TIMESTAMP) ...`), adjustment 1 minute, no liquid cluster expression (automatic clustering), `exclude_deletions = true`, `post_creation_sql = alter table dev_raw.sap.acdoca add primary key (RCLNT, RLDNR, RBUKRS, GJAHR, BELNR, DOCLN)`. Two problems for the test:
- The SQL names `dev_raw.sap.acdoca`, not `bi_test.db_jobctl.acdoca`. Once item 3.1 sends `post_creation_sql` to Databricks, a test run would alter the Dev version 2 table `dev_raw.sap.acdoca` (created 2024-11-22). Change it to `bi_test.db_jobctl.acdoca` before running I6. Done by the owner; verified 2026-12-17.
- `post_creation_sql` runs only when the table is created. `bi_test.db_jobctl.acdoca` existed (created 2026-12-17 14:27 UTC, 0 rows, no primary key), so it had to be dropped before the I6 run. Dropped by the owner; verified 2026-12-17.
- `ACDOCA` is large: `dev_raw.sap.acdoca` holds 2,691,661,382 rows, and there is no timestamp row for `bi_test.db_jobctl.acdoca`, so a normal sync would start with a full load. The I6 test therefore calls the table-creation step directly (`check_and_create_target_table`) and does not load data.

**Gaps** (need an extra config row or a one-off setup): I3 (same key twice in one batch), I5 (table without a primary key), I6 `post_creation_sql` part (`acdoca` row added, see above), I9 (a table set up to fail), I10 (no matching tables, missing secret), I11 (partitioned table). No Dev table uses `partition_expression`, so D4 depends on the production count.

## 2. Decisions

| ID | Question | Recommendation | Decision | Decided by / date |
|---|---|---|---|---|
| D1 | Failure semantics (3.8): what should the job do when a table fails? | Keep loading the remaining tables, then fail the job if any table failed. | Accepted as recommended | Owner, 2026-12-16 |
| D2 | `exec_query` strictness (3.5): raise on error everywhere, or only on critical steps? | Add a `raise_on_error` option. Use it for `CREATE TABLE`, `TRUNCATE`, source reads, writes and the timestamp MERGE. Keep comments, tags and properties as log-and-continue. | Accepted as recommended | Owner, 2026-12-16 |
| D3 | De-dup design (3.1, 3.9, 3.11). | One rewrite: delete rows older than the newest copy of their key, and only check keys loaded in this run (`zdtim_created_utc >= sync_start_time`). Keep and log exact ties instead of deleting them. | Accepted as recommended | Owner, 2026-12-16 |
| D4 | Partitioning (3.7): support it or move those tables to liquid clustering? | Count the tables first. If there are few, move them to liquid clustering. Otherwise create with `PARTITIONED BY`, split multi-column expressions, and skip clustering for partitioned tables. | Accepted: no partitioning support. 0 tables use `partition_expression` in Dev and in production (`prod_data_ingestion_framework.config.saphana_source_table`, 348 rows, read 2026-12-16), so nothing moves. Version 3 ignores the column with a warning and writes unpartitioned. | Owner, 2026-12-16 |
| D5 | Paging without a primary key (3.12). | Read such tables in one pass (no `LIMIT/OFFSET`), or require a primary key for incremental loads. | Skipped | Owner, 2026-12-16 |
| D6 | Clustering (3.2): is `CLUSTER BY AUTO` intended for every table without an expression? Which syntax is correct? | Confirm `CLUSTER BY AUTO` (no parentheses) on a scratch table. | Accepted. Syntax confirmed on scratch table `bi_test.db_jobctl.zz_dif_cluster_syntax_test` (Dev SQL warehouse, dropped): `CLUSTER BY AUTO` sets `clusterByAuto = true`; `CLUSTER BY (AUTO)` and ``CLUSTER BY ( `_AUTO_` )`` fail with `DELTA_COLUMN_NOT_FOUND_IN_SCHEMA`. Tables with no expression (NULL or empty) use automatic clustering, the same as `_AUTO_`: `CLUSTER BY AUTO` once, no `CLUSTER BY NONE` first, no change on later runs. Predictive optimization, which chooses the keys, is enabled (inherited from the `hilcorp` metastore) for `bi_test` and `prod_raw.sap`. | Owner, 2026-12-16 (no-expression rule confirmed by owner the same day) |
| D7 | Housekeeping order (3.14): move OPTIMIZE/VACUUM after the load, as in the version 2 fix? | Yes. | Accepted as recommended, implemented as specified for version 2 (section 5, item 8 of `version2_project_summary.md`): after the load, de-dup and post-sync SQL, only on success, failure logged as a warning, before "Sync completed". | Owner, 2026-12-16 |
| D8 | Notebook fallback (3.14): should missing widgets fail the run instead of using defaults with category `%`? | Fail when running as a job; keep defaults only for interactive runs. | Accepted: fail the job when widgets are missing. | Owner, 2026-12-17 |

### 2.1 Item decisions (owner, 2026-12-17)

| Item | Decision |
|---|---|
| 2.3 | Approved. The log record must show the failure: the failed `TRUNCATE` is logged as an error, `sync_rec["error"]` names the step, and the table is reported as failed in the Sync Summary and parsed log. |
| 3.4 | Approved. |
| 3.5 | Skipped. No validation of `liquid_cluster_expression`; a bad value fails the `ALTER` and is logged. |
| 4.2 | Approved after clarification: read `history(20)` and still filter for the latest `WRITE` (owner, 2026-12-17). |
| 5.13 | Duplicate config rows: a code check that fails the run when two config rows point at the same target table (owner, 2026-12-17). No table constraint, because Databricks does not enforce primary keys. |
| Order | 2.3 (with 4.2), then batch 3 (3.1, 3.4), then batch 5. Deploy to `dif_version3` and run the Dev tests after each batch (owner, 2026-12-17). |
| I6 | Owner changed the `acdoca` `post_creation_sql` to `bi_test.db_jobctl.acdoca` and dropped the table (verified 2026-12-17). |
| 5.1, 5.2, 5.3, 5.5, 5.6, 5.7, 5.8, 5.9, 5.10, 5.12, 5.13 | Approved. |
| 5.4 | Approved with a change: a NULL `batch_size` defaults to 1,000,000. |
| 5.11 | Approved through D8. |
| 5.14 | No. Date-only timestamps keep the current adjustment. |
| 6.1 | Not yet. |
| I6 | Owner added an `acdoca` config row in Dev for the `post_creation_sql` test. See section 1.1. |

## 3. Work items

### Batch 1: error reporting

Commit: `98da7b8`. Unit tests: `tests/unit/test_batch1_error_reporting.py`, 15 passed (run 2026-12-16 with `uvx --with pandas pytest tests/unit`); 13 of them fail against baseline `782f821`, so they detect the original bugs. Dev run: `181520969089645` ("dif_version3 batch 1 tests (I9, I10, I1)", spec `tests/dev/batch1_runs.json`), deployed code identical to `98da7b8`.

| ID | Issue | Change | Depends on | Tests | Code modified | Tested |
|---|---|---|---|---|---|---|
| 1.1 | 3.8 | Track failed tables in `sync_sap_data_to_raw`; after the loop, signal failure to the job. Replace `exit(status)` in `sap2databricks_raw_layer_main.py` with an exception or `dbutils.notebook.exit()`. | D1 | I9, I10 | Yes (2026-12-16, `98da7b8`) | Yes (2026-12-16, unit `test_1_1_*`, I9, I10). The job fails with a generic `RuntimeError`; the cause ("No tables found", "Secret does not exist ...") is printed in the notebook output, not in the error message. |
| 1.2 | 2.4 | In the `finally` block, call `parse_sync_log` only when `file_handler` is set, so the original return value or exception is kept. | — | U4, I10 | Yes (2026-12-16, `98da7b8`) | Yes (2026-12-16, unit `test_1_2_*`, I10) |
| 1.3 | 3.4 | `extract_sync_log_segments`: when a new "Sync started" line appears while a segment is open, close the open segment as failed and continue, instead of returning. | — | U1, I9 | Yes (2026-12-16, `98da7b8`). Also adds a "Sync Status" column and decodes logged JSON with a JSON decoder, so braces in error text don't break parsing. | Yes (2026-12-16, U1, I9) |
| 1.4 | 3.5 | Add `raise_on_error` to `exec_query` and use it for the critical steps in D2. Make `create_target_table` return False when `CREATE TABLE` fails. | D2 | U5, I1, I9 | Yes (2026-12-16, `98da7b8`). Used for `CREATE TABLE`, `TRUNCATE`, source reads and counts, the timestamp MERGE, and the target count. | Partly (2026-12-16, U5, I1 normal run, I9). A failed `TRUNCATE` is not yet exercised (see 2.3). |
| 1.5 | 2.4 | In `load_data_from_source_system`, log the outer exception with `lg.error` (not `print`), set `sync_rec["error"]`, and log the Sync Summary for failed tables too. | — | I9 | Yes (2026-12-16, `98da7b8`). `sync_rec["error"]` names the failing step. | Yes (2026-12-16, unit `test_1_5_*`, I9) |
| 1.6 | 3.14 | Add the `lg is None` check in `get_target_table_timestamp`, `run_post_sync_sql` and `dedup_target_table`. | — | U5 | Yes (2026-12-16, `98da7b8`), via a `log_message` helper. Also fixes the missing `f` prefix in the de-dup log message. | Yes (2026-12-16, U5) |

### Batch 2: data correctness

Commit: `12ab5a1` (items 2.1, 3.2, 3.3, 4.3 together), fix `1bf8feb`, D6 no-expression rule `0fd7a7a` (Dev tests `e867bcb`, run `517893741006329`). Unit tests: `tests/unit/test_batch2_3_4_dedup_cluster_housekeeping.py`, 30 tests; full suite 45 passed (run 2026-12-16 with `uv run --no-project --with pytest --with pandas pytest tests/unit -q`). 28 of the first 29 fail against baseline `782f821`; the one that passes checks the unchanged `OPTIMIZE FULL` rule. Dev runs (spec `tests/dev/batch2_runs.json`): `827542081974558` with code `12ab5a1` (scratch task failed on the quoting bug fixed in `1bf8feb`; MISC and `pra_acc_doc_hdr` tasks passed and do not use special-character cluster columns), and `202632547882728` with code `1bf8feb` (scratch task, all 14 checks passed). Deployed code verified identical to the commit before each run. Item 2.3 (with 4.2): commit `a2c0e38`; unit tests `tests/unit/test_item2_3_4_2_truncate_metrics.py`, 7 tests, full suite 68 passed (2026-12-17); 6 of the 7 fail against `5510bff` (the one that passes checks a successful `TRUNCATE`). Dev run `903960112237571` (spec `tests/dev/item2_3_4_2_runs.json`: failed `TRUNCATE` test, MISC once, `pra_acc_doc_hdr` once), all three tasks passed, deployed code identical to `a2c0e38`.

| ID | Issue | Change | Depends on | Tests | Code modified | Tested |
|---|---|---|---|---|---|---|
| 2.1 | 3.1, 3.9, 3.11 | Rewrite `dedup_target_table` per D3. Also fix the missing `f` prefix in its log message. | D3 | I2, I3, I4 | Yes (2026-12-16, `12ab5a1`). Keeps the newest copy per key by the insert audit column (`zdtim_created_utc`); deletes only older copies, so a key never loses all rows; ties are kept, counted in `sync_rec["dedup_tied_keys"]` and logged as a warning. Only keys with a row inserted since `load_start_utc_micros` (Spark time captured before the first write) are checked; skipped when no rows were loaded. View, count and DELETE raise on error, so a failed de-dup fails the table. | Yes (2026-12-16, unit `test_2_1_*`, I2, I3, I4) |
| 2.2 | 3.12 | Handle tables without a primary key per D5 in `sync_table_data`. | D5 | I5 | Skipped (D5) | Skipped (D5) |
| 2.3 | 3.5 | A failed `TRUNCATE` for `wipeNload` stops the table before any rows are written. The log shows the failure: error line, `sync_rec["error"]` naming the `TRUNCATE` step, table reported as failed (owner, 2026-12-17). | 1.4 | I1 | Yes (2026-12-17, `a2c0e38`). The `TRUNCATE` already raised since 1.4; `sync_table_data` now tracks its current step and writes it into `sync_rec["error"]` and the error line, e.g. `sync_table_data (truncate target table): [TABLE_OR_VIEW_NOT_FOUND] ...`. Other steps are named the same way (`count source rows`, `read source rows at offset N`, `write rows at offset N`, `read write metrics at offset N`). | Yes (2026-12-17, unit `test_2_3_*`, Dev run `903960112237571` task `I1_failed_truncate_and_write_metrics`: the `TRUNCATE` of `tj30` was redirected to a missing table so Spark raised a real error; run returned False; `tj30` reported failed with the step in the error; error lines for the query and the Sync Summary logged; no new `WRITE` or `TRUNCATE` in `tj30` history and row count unchanged; `tj30t` completed; "Failed tables" line logged) |

### Batch 3: behaviour

Commit: `2c656f2` (items 3.1, 3.4). Unit tests: `tests/unit/test_batch3_post_creation_audit_columns.py`, 18 tests; full suite 86 passed at `2c656f2` (2026-12-17, `uv run --no-project --with pytest --with pandas pytest tests/unit -q`, run in a clean checkout of `2c656f2`); 17 of the 18 fail against `a2c0e38`. Dev run `409911652154752` ("dif_version3 batch 3 tests (I6 post_creation_sql, 3.4 audit_columns)", spec `tests/dev/batch3_runs.json`), deployed code identical to `2c656f2` (verified 2026-12-17): task `I6_and_3_4` passed 19 of 19 checks; task `misc_normal_run` (MISC once) passed.

| ID | Issue | Change | Depends on | Tests | Code modified | Tested |
|---|---|---|---|---|---|---|
| 3.1 | 3.3 | Run `post_creation_sql` with `spark.sql`: pass `{}` instead of `jdbc_options` in `check_and_create_target_table`. | — | I6 | Yes (2026-12-17, `2c656f2`). Passes `{}` to `exec_query` and logs when the SQL was applied. | Yes (2026-12-17, unit `test_3_1_*`, Dev run `409911652154752`: `bi_test.db_jobctl.acdoca` created; `alter table bi_test.db_jobctl.acdoca add primary key (RCLNT, RLDNR, RBUKRS, GJAHR, BELNR, DOCLN)` ran through `spark.sql`, after the column tags and before the audit columns; primary key columns match; logged as applied; no errors; no rows loaded) |
| 3.2 | 3.2 | `sync_liquid_cluster`: compare `_AUTO_` before adding backticks, and stop running `CLUSTER BY NONE` then `AUTO` on every run. | D6 | I7, I8 | Yes (2026-12-16, `12ab5a1`, `1bf8feb`). Reads the current clustering from `DESCRIBE DETAIL` (`get_table_clustering`, which unquotes names such as `` `/PRA/DOC_NO` ``). NULL, empty or `_AUTO_` (any case): `CLUSTER BY AUTO` only when automatic clustering is off (NULL/empty changed from "no change" in `0fd7a7a`, D6). Column list: `CLUSTER BY (...)` only when the columns differ (case-insensitive). No more `CLUSTER BY NONE`. A bad value such as `_ATUO_` still fails the `ALTER` and is logged (validation is item 3.5). | Yes (2026-12-16, unit `test_3_2_*` incl. `test_3_2_no_expression_*`, I7, I8; D6 no-expression rule: scratch checks `D6_null_*` and `bseg` in run `517893741006329`) |
| 3.3 | 3.7 | Partitioning per D4. | D4 | I11 | Yes (2026-12-16, `12ab5a1`). `partitionBy` removed from the write; a non-empty `partition_expression` is logged as a warning and ignored. `tbl_saphana_source_table.sql` column comment updated (the live Dev and production table comments are unchanged). | Yes (2026-12-16, I1/I2 loads unpartitioned). I11 not applicable: no table uses `partition_expression`. |
| 3.4 | 3.13 | Validate `audit_columns` once in `sync_sap_data_to_raw` (not NULL, a non-empty JSON list, each entry has `tgt_column` and `dml_action`). Build `df_audit` with an explicit schema. | — | U6 | Yes (2026-12-17, `2c656f2`). `validate_audit_columns` runs before any table; an invalid value fails the run with an error naming the problem. `df_audit` uses schema `tgt_column string, dml_action string`. | Yes (2026-12-17, U6, Dev run `409911652154752`: NULL, `[]` and an entry without `dml_action` each returned False, logged the validation error and started no table; no table changed) |
| 3.5 | 3.2 (config) | Validate `liquid_cluster_expression` (reject values such as `_ATUO_`). | — | — | Skipped (owner, 2026-12-17) | Skipped |

### Batch 4: performance

Commit: item 4.1 `a1acfc1` (option 1, owner 2026-12-17). Unit tests: 13 `test_4_1_*` tests in `tests/unit/test_batch2_3_4_dedup_cluster_housekeeping.py`; full suite 61 passed (2026-12-17, `uv run --no-project --with pytest --with pandas pytest tests/unit -q`); all 13 fail against the code before `a1acfc1`. Dev run `126359817218016` (spec `tests/dev/item4_1_runs.json`), deployed code identical to `a1acfc1`. Item 4.2: commit `a2c0e38`, tested with item 2.3 (see batch 2). Item 4.3: see batch 2.

| ID | Issue | Change | Depends on | Tests | Code modified | Tested |
|---|---|---|---|---|---|---|
| 4.1 | 3.10 | Run `OPTIMIZE ... FULL` only when the cluster keys were changed in this run; otherwise run plain `OPTIMIZE`. Proposed design: `sync_liquid_cluster` records in `sync_rec` whether it ran an `ALTER TABLE ... CLUSTER BY (...)`; `vacuum_and_optimize` adds `FULL` only then. Optional later step: make per-sync OPTIMIZE/VACUUM configurable, since predictive optimization already maintains these managed tables. | 3.2 | I8 | Yes (2026-12-17, `a1acfc1`). As proposed (option 1): `init_sync_rec` adds `cluster_keys_changed = False`; `sync_liquid_cluster` sets it to True only after a successful `ALTER TABLE ... CLUSTER BY (...)`; `vacuum_and_optimize` takes `sync_rec` and adds `FULL` only when the flag is set, and logs "running OPTIMIZE FULL". Switching to `CLUSTER BY AUTO` does not set the flag. The log line parsed for "Optimize Time (min)" is unchanged. Known limit: if the sync that changed the keys fails before housekeeping, a later sync does not run FULL; plain `OPTIMIZE` and predictive optimization cluster new data only. | Yes (2026-12-17, unit `test_4_1_*`, Dev run `126359817218016`: scratch checks `4_1_*` all passed; MISC two runs passed, and `tj30` Delta history shows OPTIMIZE `isFull = false` for both runs, versus `true` for the three runs before) |
| 4.2 | 3.14 | `get_operation_metrics_on_target_table`: read only recent history for the per-batch write metrics. After each batch write, the code reads the row count it just wrote (`numOutputRows`) from the table's Delta history. It calls `history()` with no limit, which returns every commit still kept (30 days by default), then filters and sorts them. On tables written many times a day this reads thousands of history rows per batch. `history(1)` alone is not safe here: predictive optimization can commit an OPTIMIZE between the write and the read, and the code would then get the wrong commit. Proposed: `history(20)` plus the existing operation filter. Gain is small (seconds per batch). Owner approved `history(20)` with a filter for the latest `WRITE` (2026-12-17). | — | I2 | Yes (2026-12-17, `a2c0e38`). `get_operation_metrics_on_target_table` reads `history(OPERATION_METRICS_HISTORY_LIMIT)` (20) and keeps the operation filter; `sync_table_data` asks for `"WRITE"` only (it used the default WRITE/CTAS/DELETE/MERGE filter). If no `WRITE` with `numOutputRows` is among the last 20 entries, the table fails with that message instead of a `KeyError`. De-dup (`DELETE`) and post-sync SQL also use the 20-entry read. | Yes (2026-12-17, unit `test_4_2_*`, Dev run `903960112237571`: `tj30t` logged 1,063 inserted rows, equal to `numOutputRows` of the `WRITE` commits in this run; MISC and `pra_acc_doc_hdr` runs passed, `pra_acc_doc_hdr` 1,581 rows inserted, 8 older copies de-duplicated) |
| 4.3 | 3.14 | Move OPTIMIZE/VACUUM after the load. | D7 | I2 | Yes (2026-12-16, `12ab5a1`). `vacuum_and_optimize` runs in `sync_sap_data_to_raw` after a successful load (which includes de-dup and post-sync SQL) and before "Sync completed"; not run for failed tables. OPTIMIZE and VACUUM failures are logged as warnings and do not fail the table. The `OPTIMIZE FULL` rule is unchanged (item 4.1). | Yes (2026-12-16, unit `test_4_3_*`, I1, I2) |

### Batch 5: low items

Commit: items 5.1–5.8 `6dfdeea`. Unit tests: `tests/unit/test_batch5_low_items.py`, 67 tests; full suite 153 passed (2026-12-17, `uv run --no-project --with pytest --with pandas pytest tests/unit -q`); 55 of the 67 fail against `2c656f2`. The 12 that pass there check behaviour that was already right: no adjustment when `timestamp_adjustment_minutes` is 0, WHERE clauses where every used token has a value or none is stored, an expression without tokens, the `wipeNload` override, an empty `load_type`, and an empty `post_sync_sql`. Dev run `433937571861115` ("dif_version3 batch 5 tests (5.1-5.8)", spec `tests/dev/batch5_runs.json`), deployed code identical to `6dfdeea`: task `batch5_scenarios` passed 21 of 21 checks; task `pra_acc_doc_hdr_incremental_run` passed (2,127 rows inserted, 70 older copies de-duplicated, 0 duplicate loaded keys). Items 5.9–5.13: not started.

| ID | Issue | Change | Depends on | Tests | Code modified | Tested |
|---|---|---|---|---|---|---|
| 5.1 | 3.14 | Use one check (empty or NULL) for `timestamp_expression` and `timestamp_query` in all places. | — | U2 | Yes (2026-12-17, `6dfdeea`). `has_value` (not NULL, not blank) and `is_incremental` are used for the load-type decision, the empty timestamps row at creation, the source timestamp read and the timestamp write; `filter_expression` and `post_sync_sql` use the same rule. | Yes (2026-12-17, unit `test_5_1_*`, Dev run `433937571861115`: `tj30` patched in memory with `timestamp_expression = ""` and `timestamp_query = "  "` loaded as wipeNload, 566 rows, no timestamps row written) |
| 5.2 | 3.14 | Timestamp adjustment: accept `TIMESTAMPL` values with a fraction and HANA `TIMESTAMP` strings, or log a clear error. | — | U3 | Yes (2026-12-17, `6dfdeea`). `adjust_timestamp_value` handles `YYYYMMDD` (previous day, unchanged per 5.14), `YYYYMMDDHHMMSS`, `YYYYMMDDHHMMSS.fffffff` (fraction kept) and `YYYY-MM-DD HH:MM:SS[.f]` (space or `T` kept). Other formats raise; the table fails with `sync_rec["error"]` naming the value and the supported formats. | Yes (2026-12-17, unit `test_5_2_*`). Not in Dev: no Dev table stores a `TIMESTAMPL` or text timestamp; `pra_acc_doc_hdr` (`YYYYMMDDHHMMSS`) and the date-only tables still load. |
| 5.3 | 3.14 | `build_where_clause_for_sync`: don't leave `{_tstmp_token2_}` in the WHERE clause when only timestamp1 has a value. | — | U2 | Yes (2026-12-17, `6dfdeea`). Only tokens used in the expression are checked. All have values: replaced. None stored (first sync): no filter, no warning. Some missing: no filter, warning, all rows read (de-dup removes older copies). Expression without tokens: unchanged. | Yes (2026-12-17, unit `test_5_3_*`). Not in Dev: no Dev timestamps row has only one value. |
| 5.4 | 3.14 | A NULL `batch_size` defaults to 1,000,000 (owner, 2026-12-17). | — | U7 | Yes (2026-12-17, `6dfdeea`). `get_batch_size`: NULL, zero, negative or non-numeric uses `DEFAULT_BATCH_SIZE` (1,000,000) and logs it. | Yes (2026-12-17, unit `test_5_4_*`, Dev run `433937571861115`: `tj30` patched with `batch_size = NULL` logged the default and read with `Batch Size: 1000000`) |
| 5.5 | 3.14 | Warn when `load_type` is set to a value other than `wipeNload`; update the DDL comment to the supported values. | — | U7 | Yes (2026-12-17, `6dfdeea`). Warning names the value and the load type used. `tbl_saphana_source_table.sql` `load_type` comment updated; the live Dev and production table comments are unchanged. | Yes (2026-12-17, unit `test_5_5_*`, Dev run `433937571861115`: `tj30` patched with `load_type = 'merge-full'` logged the warning and loaded as wipeNload) |
| 5.6 | 3.14 | `run_post_sync_sql`: include `UPDATE` and `INSERT` in the metrics filter and report the matching row count. | — | I6 | Yes (2026-12-17, `6dfdeea`). Reads the table version before the SQL, then the newest `WRITE`/`UPDATE`/`DELETE`/`MERGE` commit after it (`INSERT` is recorded as `WRITE`). Logs `operation` and `rows` (`numOutputRows`, `numUpdatedRows`, `numDeletedRows`, or MERGE inserted+updated+deleted). No commit on the target: logged, no metrics. Failed SQL: returns False (still log-and-continue for the table, D2). Time logged even without metrics. Parser reads `rows` (falls back to `numDeletedRows` for older logs) and adds "Post-sync SQL Operation". | Yes (2026-12-17, unit `test_5_6_*`, Dev run `433937571861115` on scratch table `zz_dif_postsync_test`, dropped: UPDATE 30, DELETE 9, MERGE 10, INSERT 7 rows reported with the right operation; an earlier DELETE was not reported; an UPDATE on another table logged "no ... commit") |
| 5.7 | 3.14 | `add_additional_columns`: omit `COMMENT` when `tgt_column_comment` is missing. | — | I1 | Yes (2026-12-17, `6dfdeea`). Blank or missing comment: no clause. Backslashes and double quotes in the comment are escaped. | Yes (2026-12-17, unit `test_5_7_*`, Dev run `433937571861115` on scratch table `zz_dif_comment_test`, dropped: column without a comment has none, comment `say "hi" it's` kept) |
| 5.8 | 3.14 | `format_sync_log_metrics_df`: format "Post-sync SQL Time (min)". | — | U4 | Yes (2026-12-17, `6dfdeea`). Also formats "Post-sync SQL Rows" with thousands separators. | Yes (2026-12-17, unit `test_5_8_*`, Dev run `433937571861115`: parsed scratch log shows time `0.03` and rows `30`) |
| 5.9 | 3.14 | Remove the unused helpers listed in 3.14. | — | U5, I2 | No | No |
| 5.10 | 3.14 | `source_system_init`: validate widget values (or bind them as parameters) instead of f-string interpolation. | — | U7 | No | No |
| 5.11 | 3.14 | Notebook fallback per D8. | D8 | I10 | No | No |
| 5.12 | 3.14 | `tbl_source_system.sql`: fix `"nullability"` to `"tgt_column_nullability"` in the `audit_columns` example, and check the config row. | — | Review | No | No |
| 5.13 | 3.14 | `tbl_saphana_source_table.sql`: add comments for `post_sync_sql` and `exclude_deletions`. Duplicate config rows: `sync_sap_data_to_raw` fails the run, before any table is loaded, when two selected config rows point at the same target table (owner, 2026-12-17). | — | Review, U7 | No | No |
| 5.14 | 3.11 | Date-only timestamps (`YYYYMMDD`): `timestamp_adjustment_minutes` moves them back a whole day, so each sync re-reads everything since yesterday (seen on `bseg`: 1,485,333 of 1,485,438 rows re-read were older copies). Option: skip the adjustment for date-only values. | Owner: no (2026-12-17) | U3, I2 | Skipped | Skipped |

### Batch 6: pre-deployment

Commit: —

| ID | Issue | Change | Depends on | Tests | Code modified | Tested |
|---|---|---|---|---|---|---|
| 6.1 | 3.6 | Rename the `prod_raw.sap` columns that hold substituted special characters (for example `_SAPF15_STATUS`) to the SAP names, just before cutover. | List of affected tables and columns. Owner: not yet (2026-12-17). | I12 | No | No |

## 4. Tests

### 4.1 Local unit tests (pytest)

| ID | Covers | What it checks | Passing |
|---|---|---|---|
| U1 | `extract_sync_log_segments` | A log with a failed table in the middle returns segments for the tables before and after it, plus the failed one. | Yes (2026-12-16, `test_u1_*`) |
| U2 | `build_where_clause_for_sync`, timestamp checks | Correct WHERE clause with no tokens, one token, both tokens, and empty or NULL expressions. | Yes (2026-12-17, `test_5_1_*`, `test_5_3_*`) |
| U3 | Timestamp adjustment | `YYYYMMDD`, `YYYYMMDDHHMMSS`, `TIMESTAMPL` with a fraction, and a HANA `TIMESTAMP` string. | Yes (2026-12-17, `test_5_2_*`) |
| U4 | `parse_sync_log`, `format_sync_log_metrics_df`, `finally` path | A sample log parses into the expected rows and formatted columns; no crash when there is no log file. | Yes (2026-12-17): parsing and the `finally` path (`test_u1_parse_*`, `test_1_2_*`, 2026-12-16); post-sync parsing and `format_sync_log_metrics_df` (`test_5_6_parser_*`, `test_5_8_*`). |
| U5 | `exec_query`, `build_column_clause` and helpers | `raise_on_error` raises; the default logs and returns `None`; the column lists and join clauses match expected strings. | Partly (2026-12-16): `exec_query`, `log_message` and `create_target_table` are covered (`test_u5_*`); `build_column_clause` and the helpers are not. |
| U6 | `audit_columns` validation | NULL, `[]`, invalid JSON, and a missing key are rejected; the standard two-column config passes. | Yes (2026-12-17, `test_3_4_*` in `test_batch3_post_creation_audit_columns.py`) |
| U7 | Config edge cases | NULL `batch_size`, unsupported `load_type`, unexpected widget values. | Partly (2026-12-17): `batch_size` and `load_type` (`test_5_4_*`, `test_5_5_*`); widget values are item 5.10. |

### 4.2 Integration tests (scratch schema)

Each test runs version 3 against the scratch config from S3. For load tests, compare row counts and a key-level checksum with the version 2 output for the same source table.

| ID | Test table / scenario | What it checks | Passing |
|---|---|---|---|
| I1 | `wipeNload` table, first load and reload; one run with `TRUNCATE` made to fail | Table created with comments, tags, computed and audit columns; reload replaces rows; a failed `TRUNCATE` stops the table. | Partly. Reload (2026-12-16, run `181520969089645`): `tj30t` history shows `TRUNCATE` then `WRITE` of 1,063 rows and the table holds 1,063 rows. Failed `TRUNCATE` (2026-12-17, run `903960112237571`, see item 2.3): passed. Table creation is not tested yet for a `wipeNload` table (I6 covers creation for `acdoca`). |
| I2 | Incremental table with a primary key, two runs with source changes between them | Only changed rows are read; after de-dup each key has one row, the newest. | Yes (2026-12-16, run `827542081974558`, `pra_acc_doc_hdr` only, 5.8M rows): run 1 read 15,788 rows, run 2 read 8 rows and de-dup deleted 8 older copies; after each run 0 keys loaded in the run had more than one row. Housekeeping logged after the load and before "Sync completed". |
| I3 | Incremental table with the same key twice in one batch | De-dup never deletes every copy of a key. | Yes (2026-12-16, run `202632547882728`, scratch table `zz_dif_dedup_test`, dropped): a key with three copies kept the newest; a key whose two newest copies shared a timestamp kept both (tie warning, `dedup_tied_keys` = 1) and lost only its older copy; a key loaded before the run start was not checked; in whole-table mode every key kept at least one row. |
| I4 | Large incremental table | De-dup only checks keys loaded in this run (check the query plan or the run time). | Yes for `bseg` (2026-12-16, run `517893741006329`, task `bseg_incremental_two_runs`, code `e867bcb`, spec `tests/dev/batch2_bseg_runs.json`): two syncs inserted 4,507,421 and 1,485,438 rows; de-dup took 0.61 and 0.45 min and deleted 85 and 1,485,333 older copies; 0 duplicate loaded keys after each sync; afterwards the whole table had 387,387,998 rows and 387,387,998 distinct keys. Earlier: scratch table (I3), `pra_acc_doc_hdr` 0.04 and 0.11 min. Not run on `pra_acct_doc` (15.3B rows). |
| I5 | Table without a primary key | No duplicated or skipped rows across pages. | Skipped (D5) |
| I6 | Table with `post_creation_sql` and `post_sync_sql` | `post_creation_sql` runs in Databricks; post-sync metrics are correct. | Partly. `post_creation_sql` (2026-12-17, run `409911652154752`, `acdoca`, see item 3.1): passed. Post-sync metrics (2026-12-17, run `433937571861115`, scratch table, see item 5.6): passed. Not run with the real `bkpf` `post_sync_sql` (it deletes from `bseg`, a different table, so it would log "no ... commit"). |
| I7 | Table with `liquid_cluster_expression = '_AUTO_'` | `clusterByAuto` is true after the run. | Yes (2026-12-16): `tj30t` after both MISC runs in `827542081974558`; scratch table in `202632547882728`, with no `CLUSTER BY` on the repeat call. D6 no-expression rule (run `517893741006329`): scratch table with explicit keys switched to `clusterByAuto = true` by a NULL expression, no change on the repeat call; `bseg` (no expression) stayed `clusterByAuto = true` with no `CLUSTER BY` in either sync. |
| I8 | Table with explicit cluster keys, two runs | Keys applied on the first run; second run does not run `OPTIMIZE FULL` or change the clustering. | Partly (2026-12-16): clustering is applied once and not changed again (`tj30`, `pra_acc_doc_hdr` in `827542081974558`; scratch table with `/PRA/DOC_NO` in `202632547882728`). `OPTIMIZE FULL` still runs on every sync; that is item 4.1. |
| I9 | A run with one table set up to fail between two good tables | The failed table is logged with its error and summary; the tables after it appear in the parsed summary. | Yes (2026-12-16, run `181520969089645`, notebook `test_batch1_failures`): failure injected for `tj30` (first MISC table); `tj30` reported failed with its error, `tj30t` completed (1,063 rows), run returned False, "Failed tables" line logged. MISC has no table before `tj30`. |
| I10 | A run with no matching tables, and one with a missing secret | The job reports failure with the real error, not `AttributeError`. | Yes (2026-12-16, run `181520969089645`): both tasks failed with `RuntimeError`, no `AttributeError`. The cause is in the notebook output, not in the error message (see 1.1). |
| I11 | Table with `partition_expression` | Per D4: loads succeed, and clustering is handled correctly. | Not applicable (D4): no Dev or production table sets `partition_expression`. The warning path is covered by code review only. |
| I12 | Renamed `prod_raw.sap` columns (copy of one affected table) | Column map matches all columns; no "not found" warnings; existing rows unchanged. | No |

## 5. Change log

| Date | Batch / item | Change | By |
|---|---|---|---|
| 2026-12-16 | — | Plan created from the QA review. | Kiro |
| 2026-12-16 | S1 | Local git repository created; baseline commits `51b269d` (version2) and `782f821` (version3). | Kiro |
| 2026-12-16 | S1 | Remote `origin` added and `main` pushed to GitHub. | Kiro |
| 2026-12-16 | S2, S3, S5, S6 | Connected to Dev (`DEV` profile); recorded the test config in section 1.1 (read-only queries). | Kiro |
| 2026-12-16 | S6 | `bkpf` liquid cluster value corrected from `_ATUO_` to `_AUTO_` in Dev config. | Owner (verified by Kiro) |
| 2026-12-16 | S5 | Dev test harness added (`tests/dev/`); baseline version3 deployed to `dif_version3`; read-only smoke run passed. | Kiro |
| 2026-12-16 | S5 | Cross-check: exported `dif_version3` code from Dev; `dataIngestionFramework.py` and `sap2databricks_raw_layer_main` match baseline `782f821` line for line. | Kiro |
| 2026-12-16 | Batch 1 | Code (items 1.1–1.6), unit tests and Dev tests committed in `98da7b8`; Dev run `181520969089645`. | Kiro |
| 2026-12-16 | Batch 1 | Verified: deployed Dev code matches `98da7b8`; 15 unit tests pass (13 fail on baseline); Dev run results checked; status columns updated. | Kiro |
| 2026-12-16 | D3–D7 | Decisions recorded (D3, D4, D6, D7 accepted; D5 skipped). Production `partition_expression` count read (0). `CLUSTER BY AUTO` syntax checked on a scratch table. | Owner / Kiro |
| 2026-12-16 | 2.1, 3.2, 3.3, 4.3 | Code in `12ab5a1` and `1bf8feb`; 45 unit tests pass; Dev runs `827542081974558` and `202632547882728`. | Kiro |
| 2026-12-16 | D6, 3.2 | Owner confirmed: tables with no expression use `CLUSTER BY AUTO`. Code `0fd7a7a`, Dev tests `e867bcb`; 49 unit tests pass (4 new fail on the previous code). | Owner / Kiro |
| 2026-12-16 | 2.1 (I4), D6 | Dev run `517893741006329`: scratch checks (16 of 16) and two `bseg` syncs passed; whole-table duplicate check on `bseg` clean. Recommendation for 4.1 recorded. | Kiro |
| 2026-12-17 | 4.1 | Owner chose option 1. Code `a1acfc1`; 61 unit tests pass (13 new fail on the previous code); Dev run `126359817218016` passed (scratch 22 of 22 checks, MISC two runs; `tj30` OPTIMIZE `isFull = false`). | Owner / Kiro |
| 2026-12-17 | D8, items | Owner decisions recorded in section 2.1 (approved: 2.3, 3.4, 5.1–5.13 with 5.4 defaulting to 1,000,000; skipped: 3.5, 5.14; not yet: 6.1; 4.2 clarified). `acdoca` config row checked for I6. | Owner / Kiro |
| 2026-12-17 | 2.3, 4.2 | Code `a2c0e38`; 68 unit tests pass (6 of 7 new fail on `5510bff`); Dev run `903960112237571` passed (failed `TRUNCATE` on `tj30`, MISC once, `pra_acc_doc_hdr` once). | Kiro |
| 2026-12-17 | — | Added always-included steering file `.kiro/steering/session-continuity.md` (commit `72f0685`): one session only, check git and this change log before attributing work, log every side-effecting action here in the same turn. Corrected the batch 1 entry, which said "earlier session"; there is only one session. | Kiro |
| 2026-12-17 | 3.1, 3.4 | Code `2c656f2`; 86 unit tests pass at `2c656f2` (17 of 18 new fail on `a2c0e38`); Dev run `409911652154752` passed (I6 `post_creation_sql` on `acdoca`, 19 of 19 checks; MISC once), deployed code identical to `2c656f2`. The run was made at 10:21 but not logged then; recorded now from the run output. | Kiro |
| 2026-12-17 | 5.1–5.8 | Code `6dfdeea` (changes saved 10:23, reviewed and completed: `post_sync_sql` check in `load_data_from_source_system` uses the same empty rule; `load_type` DDL comment updated). 153 unit tests pass (67 new in `test_batch5_low_items.py`; 55 of them fail on `2c656f2`). Deployed to `dif_version3` (verified identical to `6dfdeea`); Dev run `433937571861115` submitted (spec `tests/dev/batch5_runs.json`). | Kiro |
| 2026-12-17 | 5.1–5.8 | Dev run `433937571861115` passed: `batch5_scenarios` 21 of 21 checks (MISC sync with `tj30` patched in memory for 5.1, 5.4, 5.5; post-sync metrics and column comments on scratch tables `zz_dif_postsync_test`, `zz_dif_postsync_other`, `zz_dif_comment_test`, all dropped); `pra_acc_doc_hdr` incremental sync passed. Loaded `tj30` (566 rows), `tj30t` (1,063) and `pra_acc_doc_hdr` (2,127 inserted, 70 de-duplicated) in `bi_test.db_jobctl`. No config rows changed. Status columns updated. | Kiro |
| 2026-12-17 | — | Fixed the Kiro error `ENOENT ... mkdir '...\snapshots\<id>\c:\Users\jshelat\AppData\Local\Temp'`. Cause: file tools were used on scratch files in `$env:TEMP`, and Kiro's snapshot path for a file outside the workspace includes the drive letter, which Windows rejects. Fix: scratch files now go in `.scratch/` (added to `.gitignore`), and a new always-included steering file `.kiro/steering/scratch-files.md` forbids file tools outside the workspace. Deleted the agent's old scratch folders `$env:TEMP\dif_*` (10 folders of Dev exports and diffs; no records). | Kiro |

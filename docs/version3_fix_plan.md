# Data Ingestion Framework (DIF) - Version 3 Fix Plan

Status: DRAFT, created 2026-12-16. Batch 1 code modified and tested (commit `98da7b8`); batches 2 to 6 not started.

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

**Gaps** (need an extra config row or a one-off setup): I3 (same key twice in one batch), I5 (table without a primary key), I6 `post_creation_sql` part, I9 (a table set up to fail), I10 (no matching tables, missing secret), I11 (partitioned table). No Dev table uses `partition_expression`, so D4 depends on the production count.

## 2. Decisions

| ID | Question | Recommendation | Decision | Decided by / date |
|---|---|---|---|---|
| D1 | Failure semantics (3.8): what should the job do when a table fails? | Keep loading the remaining tables, then fail the job if any table failed. | Accepted as recommended | Owner, 2026-12-16 |
| D2 | `exec_query` strictness (3.5): raise on error everywhere, or only on critical steps? | Add a `raise_on_error` option. Use it for `CREATE TABLE`, `TRUNCATE`, source reads, writes and the timestamp MERGE. Keep comments, tags and properties as log-and-continue. | Accepted as recommended | Owner, 2026-12-16 |
| D3 | De-dup design (3.1, 3.9, 3.11). | One rewrite: delete rows older than the newest copy of their key, and only check keys loaded in this run (`zdtim_created_utc >= sync_start_time`). Keep and log exact ties instead of deleting them. | Open | |
| D4 | Partitioning (3.7): support it or move those tables to liquid clustering? | Count the tables first. If there are few, move them to liquid clustering. Otherwise create with `PARTITIONED BY`, split multi-column expressions, and skip clustering for partitioned tables. | Open | Dev: 0 tables use `partition_expression`. **[TBD: production count]** |
| D5 | Paging without a primary key (3.12). | Read such tables in one pass (no `LIMIT/OFFSET`), or require a primary key for incremental loads. | Open | |
| D6 | Clustering (3.2): is `CLUSTER BY AUTO` intended for every table without an expression? Which syntax is correct? | Confirm `CLUSTER BY AUTO` (no parentheses) on a scratch table. | Open | |
| D7 | Housekeeping order (3.14): move OPTIMIZE/VACUUM after the load, as in the version 2 fix? | Yes. | Open | |
| D8 | Notebook fallback (3.14): should missing widgets fail the run instead of using defaults with category `%`? | Fail when running as a job; keep defaults only for interactive runs. | Open | |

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

Commit: —

| ID | Issue | Change | Depends on | Tests | Code modified | Tested |
|---|---|---|---|---|---|---|
| 2.1 | 3.1, 3.9, 3.11 | Rewrite `dedup_target_table` per D3. Also fix the missing `f` prefix in its log message. | D3 | I2, I3, I4 | No | No |
| 2.2 | 3.12 | Handle tables without a primary key per D5 in `sync_table_data`. | D5 | I5 | No | No |
| 2.3 | 3.5 | A failed `TRUNCATE` for `wipeNload` stops the table before any rows are written. | 1.4 | I1 | No | No |

### Batch 3: behaviour

Commit: —

| ID | Issue | Change | Depends on | Tests | Code modified | Tested |
|---|---|---|---|---|---|---|
| 3.1 | 3.3 | Run `post_creation_sql` with `spark.sql`: pass `{}` instead of `jdbc_options` in `check_and_create_target_table`. | — | I6 | No | No |
| 3.2 | 3.2 | `sync_liquid_cluster`: compare `_AUTO_` before adding backticks, and stop running `CLUSTER BY NONE` then `AUTO` on every run. | D6 | I7, I8 | No | No |
| 3.3 | 3.7 | Partitioning per D4. | D4 | I11 | No | No |
| 3.4 | 3.13 | Validate `audit_columns` once in `sync_sap_data_to_raw` (not NULL, a non-empty JSON list, each entry has `tgt_column` and `dml_action`). Build `df_audit` with an explicit schema. | — | U6 | No | No |

### Batch 4: performance

Commit: —

| ID | Issue | Change | Depends on | Tests | Code modified | Tested |
|---|---|---|---|---|---|---|
| 4.1 | 3.10 | Run `OPTIMIZE ... FULL` only when the cluster keys were changed in this run; otherwise run plain `OPTIMIZE`. | 3.2 | I8 | No | No |
| 4.2 | 3.14 | `get_operation_metrics_on_target_table`: read `history(1)` for the per-batch write metrics. | — | I2 | No | No |
| 4.3 | 3.14 | Move OPTIMIZE/VACUUM after the load. | D7 | I2 | No | No |

### Batch 5: low items

Commit: —

| ID | Issue | Change | Depends on | Tests | Code modified | Tested |
|---|---|---|---|---|---|---|
| 5.1 | 3.14 | Use one check (empty or NULL) for `timestamp_expression` and `timestamp_query` in all places. | — | U2 | No | No |
| 5.2 | 3.14 | Timestamp adjustment: accept `TIMESTAMPL` values with a fraction and HANA `TIMESTAMP` strings, or log a clear error. | — | U3 | No | No |
| 5.3 | 3.14 | `build_where_clause_for_sync`: don't leave `{_tstmp_token2_}` in the WHERE clause when only timestamp1 has a value. | — | U2 | No | No |
| 5.4 | 3.14 | Treat NULL `batch_size` as a single read, or reject it with a clear error. | — | U7 | No | No |
| 5.5 | 3.14 | Warn when `load_type` is set to a value other than `wipeNload`; update the DDL comment to the supported values. | — | U7 | No | No |
| 5.6 | 3.14 | `run_post_sync_sql`: include `UPDATE` and `INSERT` in the metrics filter and report the matching row count. | — | I6 | No | No |
| 5.7 | 3.14 | `add_additional_columns`: omit `COMMENT` when `tgt_column_comment` is missing. | — | I1 | No | No |
| 5.8 | 3.14 | `format_sync_log_metrics_df`: format "Post-sync SQL Time (min)". | — | U4 | No | No |
| 5.9 | 3.14 | Remove the unused helpers listed in 3.14. | — | U5, I2 | No | No |
| 5.10 | 3.14 | `source_system_init`: validate widget values (or bind them as parameters) instead of f-string interpolation. | — | U7 | No | No |
| 5.11 | 3.14 | Notebook fallback per D8. | D8 | I10 | No | No |
| 5.12 | 3.14 | `tbl_source_system.sql`: fix `"nullability"` to `"tgt_column_nullability"` in the `audit_columns` example, and check the config row. | — | Review | No | No |
| 5.13 | 3.14 | `tbl_saphana_source_table.sql`: add comments for `post_sync_sql` and `exclude_deletions`; decide whether to add a uniqueness check on config rows. | — | Review | No | No |

### Batch 6: pre-deployment

Commit: —

| ID | Issue | Change | Depends on | Tests | Code modified | Tested |
|---|---|---|---|---|---|---|
| 6.1 | 3.6 | Rename the `prod_raw.sap` columns that hold substituted special characters (for example `_SAPF15_STATUS`) to the SAP names, just before cutover. | List of affected tables and columns | I12 | No | No |

## 4. Tests

### 4.1 Local unit tests (pytest)

| ID | Covers | What it checks | Passing |
|---|---|---|---|
| U1 | `extract_sync_log_segments` | A log with a failed table in the middle returns segments for the tables before and after it, plus the failed one. | Yes (2026-12-16, `test_u1_*`) |
| U2 | `build_where_clause_for_sync`, timestamp checks | Correct WHERE clause with no tokens, one token, both tokens, and empty or NULL expressions. | No |
| U3 | Timestamp adjustment | `YYYYMMDD`, `YYYYMMDDHHMMSS`, `TIMESTAMPL` with a fraction, and a HANA `TIMESTAMP` string. | No |
| U4 | `parse_sync_log`, `format_sync_log_metrics_df`, `finally` path | A sample log parses into the expected rows and formatted columns; no crash when there is no log file. | Partly (2026-12-16): parsing and the `finally` path are covered (`test_u1_parse_*`, `test_1_2_*`); `format_sync_log_metrics_df` is not. |
| U5 | `exec_query`, `build_column_clause` and helpers | `raise_on_error` raises; the default logs and returns `None`; the column lists and join clauses match expected strings. | Partly (2026-12-16): `exec_query`, `log_message` and `create_target_table` are covered (`test_u5_*`); `build_column_clause` and the helpers are not. |
| U6 | `audit_columns` validation | NULL, `[]`, invalid JSON, and a missing key are rejected; the standard two-column config passes. | No |
| U7 | Config edge cases | NULL `batch_size`, unsupported `load_type`, unexpected widget values. | No |

### 4.2 Integration tests (scratch schema)

Each test runs version 3 against the scratch config from S3. For load tests, compare row counts and a key-level checksum with the version 2 output for the same source table.

| ID | Test table / scenario | What it checks | Passing |
|---|---|---|---|
| I1 | `wipeNload` table, first load and reload; one run with `TRUNCATE` made to fail | Table created with comments, tags, computed and audit columns; reload replaces rows; a failed `TRUNCATE` stops the table. | Partly (2026-12-16, run `181520969089645`): MISC run succeeded; `tj30t` history shows `TRUNCATE` then `WRITE` of 1,063 rows and the table holds 1,063 rows. Table creation and a failed `TRUNCATE` are not tested yet. |
| I2 | Incremental table with a primary key, two runs with source changes between them | Only changed rows are read; after de-dup each key has one row, the newest. | No |
| I3 | Incremental table with the same key twice in one batch | De-dup never deletes every copy of a key. | No |
| I4 | Large incremental table | De-dup only checks keys loaded in this run (check the query plan or the run time). | No |
| I5 | Table without a primary key | No duplicated or skipped rows across pages. | No |
| I6 | Table with `post_creation_sql` and `post_sync_sql` | `post_creation_sql` runs in Databricks; post-sync metrics are correct. | No |
| I7 | Table with `liquid_cluster_expression = '_AUTO_'` | `clusterByAuto` is true after the run. | No |
| I8 | Table with explicit cluster keys, two runs | Keys applied on the first run; second run does not run `OPTIMIZE FULL` or change the clustering. | No |
| I9 | A run with one table set up to fail between two good tables | The failed table is logged with its error and summary; the tables after it appear in the parsed summary. | Yes (2026-12-16, run `181520969089645`, notebook `test_batch1_failures`): failure injected for `tj30` (first MISC table); `tj30` reported failed with its error, `tj30t` completed (1,063 rows), run returned False, "Failed tables" line logged. MISC has no table before `tj30`. |
| I10 | A run with no matching tables, and one with a missing secret | The job reports failure with the real error, not `AttributeError`. | Yes (2026-12-16, run `181520969089645`): both tasks failed with `RuntimeError`, no `AttributeError`. The cause is in the notebook output, not in the error message (see 1.1). |
| I11 | Table with `partition_expression` | Per D4: loads succeed, and clustering is handled correctly. | No |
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
| 2026-12-16 | Batch 1 | Code (items 1.1–1.6), unit tests and Dev tests committed in `98da7b8`; Dev run `181520969089645`. | Kiro (earlier session) |
| 2026-12-16 | Batch 1 | Verified: deployed Dev code matches `98da7b8`; 15 unit tests pass (13 fail on baseline); Dev run results checked; status columns updated. | Kiro |

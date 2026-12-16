# Data Ingestion Framework (DIF) - Version 2

Status: DRAFT, version 2 review complete as of 2026-12-16 (section 12 lists the work done). Items marked **[TBD]** need input from the project owner. Based on the code in `version2/` and on the production configuration and jobs read on 2026-12-16.
Scope: `version2/` only. Version 3 will be documented separately when its code is added.

## 1. Purpose

Ingest SAP HANA (S/4 HANA, source system `s4p`) data into the Databricks raw layer as Delta tables. A config-driven framework decides what is loaded, how it is loaded, and in what order. Adding a table to the ingestion means adding a row to a config table, not writing code.

## 2. Files in `version2/`

| File | Role |
|---|---|
| `sap2databricks_raw_layer_main.py` | Databricks notebook entry point. Reads job parameters (widgets) and calls `sync_sap_data_to_raw`. |
| `dataIngestionFramework.py` | Library (~2,350 lines). All sync logic. Imported by the notebook as `sap_databricks_sync_sdk.src.dataIngestionFramework`. |
| `deletion_main.py` | Draft entry point for the source-deletion process (section 9). Work in progress. |
| `deletion_functions.py` | Draft helper functions for the deletion process (section 9). Work in progress. |
| `deletion_snippet.py` | Draft SQL cell that deletes target rows whose primary key is missing from the source key snapshot (section 9.5). Run manually. |
| `tbl_source_system.sql` | DDL: `<catalog>.config.source_system` |
| `tbl_saphana_source_table.sql` | DDL: `<catalog>.config.saphana_source_table` |
| `tbl_saphana_s4p_timestamps.sql` | DDL: `<catalog>.sync_ts.saphana_s4p_timestamps` |

## 3. Governing tables

Ingestion is driven by three tables. The DDL files use the `prod_data_ingestion_framework` catalog; the catalog is a job parameter, so dev uses `dev_data_ingestion_framework`.

### 3.1 `config.source_system` (one row per source system)

Primary key: `source_system`.

| Column | Meaning |
|---|---|
| `source_type` | Kind of source: sql, oracle, saphana, datasphere. Selects which `<source_type>_source_table` is read. |
| `source_system` | Label for the source, e.g. `s4p`, `enertia`, `freestone-procount`. |
| `target_catalog`, `target_schema` | Where Databricks tables for this source are created. |
| `audit_columns` | JSON array of audit columns added to every target table (e.g. `zdtim_created_utc`, `zdtim_updated_utc`). Entries carry a `dml_action` (`insert` or `insert,update`) that the legacy `build_update_clause` used to decide which audit columns a MERGE updates. The current append flow does not use it. |
| `special_character_substitution` | JSON find/replace list applied to column names, e.g. `[{"find": "/", "replace": "_"}]`. Needed because SAP names such as `/BIC/...` are not valid Databricks column names. |
| `s3bucket_log_path` | S3 bucket where the run log file is uploaded. |

### 3.2 `config.saphana_source_table` (one row per source table)

Primary key: `source_system`, `source_schema`, `source_table`. Naming pattern is `<source_type>_source_table`, so other source types would get their own table. This document covers SAP HANA only.

| Column | Meaning |
|---|---|
| `source_system` | Joins to `source_system.source_system`. |
| `source_schema`, `source_table` | HANA schema and table. |
| `target_table` | Databricks table name. Catalog and schema come from `source_system`. |
| `filter_expression` | Horizontal filter, appended to the source query's WHERE clause. |
| `partition_expression` | Databricks partition columns. Applied after the initial load only. |
| `liquid_cluster_expression` | Liquid clustering columns, or `_AUTO_` for automatic clustering. Used in housekeeping and in the duplicate-removal join. |
| `timestamp_expression` | Source-side predicate for incremental loads, with tokens `{_tstmp_token1_}` and `{_tstmp_token2_}` replaced by the stored timestamps. |
| `timestamp_query` | Query run on the source to capture the current high-water-mark value(s). If it ends with `from`, the source table is appended automatically. First two columns become `timestamp1` and `timestamp2`. |
| `timestamp_adjustment_minutes` | Minutes subtracted from the stored timestamps before use, so late-arriving rows are not missed. Supports `YYYYMMDDHHMMSS` and `YYYYMMDD` formats. |
| `batch_size` | Rows per JDBC read (LIMIT/OFFSET paging). |
| `suspend_sync` | `true` excludes the table from runs. |
| `computed_column` | JSON array of extra target columns with a source expression (e.g. a `ZDB_LC_TIMESTAMP` derived from SAP `TIMESTAMP`, or a concatenated column for clustering). |
| `post_creation_sql` | Databricks SQL run once, right after the target table is created. |
| `post_sync_sql` | Databricks SQL run after every successful load. |
| `sync_order` | Tables run in ascending order. Used to order master-detail pairs: a detail table gets a lower value than its master (section 8.4). |
| `load_type` | Optional. Set to `wipeNload` to force a full reload even when `timestamp_expression` is set. Otherwise leave empty and the type is inferred (section 4.4). The values `append`, `merge-full` and `merge-incremental` are legacy and no longer used. |
| `data_sync_category`, `data_sync_frequency` | Labels used to select which tables a job run picks up (matched with SQL `LIKE`; NULL matches everything). |
| `exclude_deletions` | `true` excludes the table from source-deletion handling (section 4.6). Not read by `dataIngestionFramework.py`. The draft deletion process (section 9) uses it. |

### 3.3 `sync_ts.<source_type>_<source_system>_timestamps` (one row per target table)

Created on demand by the framework if missing (`create_timestamp_table`). Key is `target_catalog`, `target_schema`, `target_table`.

Holds `timestamp1`, `timestamp2` (strings) plus `zdtim_created_utc` and `zdtim_updated_utc`. These are the high-water marks from the last successful sync. Written with a MERGE after each load.

## 4. Runtime flow

### 4.1 Job parameters (notebook widgets)

`catalog_name`, `source_type`, `source_system`, `data_sync_category`, `data_sync_frequency`, and optional `max_parallel_tables` (default 1). If widgets are missing, the notebook falls back to dev defaults (`dev_data_ingestion_framework`, `saphana`, `s4p`, `Prod Workload`, `IntraDaily`).

### 4.2 `sync_sap_data_to_raw`

1. Reads JDBC connection settings from a Databricks secret scope named `<source_type>-<source_system>` (keys `user`, `password`, `jdbc_url`, `jdbc_driver_class`). A Snowflake branch exists in `get_source_system_option`.
2. `source_system_init` joins `<source_type>_source_table` to `source_system`, filters by system, category, frequency and `suspend_sync = false`, and orders by `sync_order, target_table`. No rows means the run returns False.
3. Sets up a log file under `/dbfs/tmp/<source_type>_<source_system>/`, named `<system>_to_databricks_<category>_<frequency>_<yyyymmdd_hhmm>.log`.
4. Validates the JSON in `audit_columns` and `special_character_substitution`.
5. `run_table_syncs` loops over tables.
   - `max_parallel_tables <= 1`: sequential.
   - `> 1`: tables are grouped by `sync_order`. Groups run in sequence. Tables within a group run in a thread pool. Each table's log is buffered and written as one block so `parse_sync_log` still works. Duplicate target tables in one group force sequential execution. An uncaught exception cancels queued tables and re-raises.
6. In `finally`, closes the log, uploads it to S3 (if `s3bucket_log_path` is set), parses it and prints a semicolon-separated metrics summary (records read/inserted, sync time, dedup rows, OPTIMIZE and VACUUM times).

### 4.3 Per-table sync (`sync_one_table` / `load_data_from_source_system`)

1. `run_housekeeping_tasks`: if the target exists, `OPTIMIZE` (`OPTIMIZE FULL` when explicit liquid cluster columns are set), then `VACUUM ... RETAIN 24 HOURS`. This runs at the start of the table's sync, before the load (section 5, item 8).
2. Validate `computed_column` JSON.
3. Read source column metadata from HANA `sys.table_columns`, primary keys from `sys.indexes`/`sys.index_columns`, and SAP descriptions from `DD03VT`. HANA types are mapped to Spark types. Special-character substitution produces `src_column_alias`.
4. `check_and_create_target_table`. If the target is missing:
   - create it from the source column list, with column comments from `DD03VT` and the table comment from `DD02T`;
   - run `post_creation_sql`;
   - set Delta properties (column defaults, `dataSkippingNumIndexedCols=-1`, column mapping by name, optimize write, deletion vectors);
   - add computed columns, then audit columns;
   - tag columns with `ROLLNAME`, `DOMNAME`, `CHECKTABLE` from `DD03VT`;
   - write an empty timestamp row if the table is incremental.
   Then, if no primary key exists, add the source primary key as `PRIMARY KEY ... RELY`.
5. Build the column map (full join of source and target columns). New source columns missing from the target are logged as warnings. Schema evolution on write comes from `mergeSchema=true`.
6. Determine load type (section 4.4) and build the WHERE clause: `WHERE 1=1 AND <filter_expression> AND <timestamp_expression with tokens replaced>`.
7. `wipeNload` truncates the target. If `timestamp_query` is set, read the current source timestamps now, before the first data read (section 5, item 3).
8. Read loop: `SELECT ... FROM schema."table" src <where> ORDER BY <pk> LIMIT <batch_size> OFFSET <n>` through JDBC, append to the Delta table, read `numOutputRows` from the table history, repeat until a batch returns fewer than `batch_size` rows.
9. Save the source timestamps read in step 7 to the timestamps table. This happens only after every batch has been written. If any earlier step fails, the stored timestamps stay unchanged and the next run repeats the same window.
10. On first creation, apply partitioning if `partition_expression` is set.
11. `remediate_duplicates`: find rows sharing a primary key (ranked by the first audit column, newest first), and delete the older ones. Skipped if there is no primary key.
12. Run `post_sync_sql` and log its metrics.

### 4.4 Load type resolution

| Condition | Load type |
|---|---|
| `timestamp_expression` is null (and no `timestamp_query`) | `wipeNload` (truncate and reload) |
| `timestamp_expression` or `timestamp_query` is set | Incremental. The code labels it `append` internally (section 4.5). |
| `load_type = 'wipeNload'` in config | forces `wipeNload` even if `timestamp_expression` is set |

### 4.5 Why incremental loads append instead of merge

The stored timestamp is moved back by `timestamp_adjustment_minutes` before it is used as the filter. This overlap prevents missed rows. The selected rows, which can include rows already loaded, are appended to the target. At the end of the sync, `remediate_duplicates` keeps the newest row per primary key (ordered by the first audit column, `zdtim_created_utc`, descending) and deletes the rest. MERGE was dropped because it was very slow on large tables. This is why the code labels incremental loads `append` internally.

### 4.6 Source deletions and `exclude_deletions`

Records deleted at the source need to be removed in Databricks. The rules:

- **wipeNload tables** need no deletion handling. The full reload replaces everything.
- **Incremental tables** are candidates for deletion handling, because the incremental load never sees deleted rows.
- **Exception, master-detail tables:** when a detail table has no timestamp, its rows are deleted by the absence of the matching record in the master table, not by comparison with the source detail table.
- **Exception, ledger-style tables** (`acdoca`, `pra_acct_doc`): deletions at the source are a manual exercise and are handled manually on the Databricks side as well.
- `exclude_deletions = true` is the config flag that marks a table as excluded from the deletion process.

`dataIngestionFramework.py` does not read this flag or delete rows. The draft deletion process (section 9) reads it and skips tables where it is true. In production, the flag is `true` on 7 active incremental tables and `false` or NULL on all others. Section 8.4 lists the 7 tables and the reason for each.

## 5. Observations, decisions and fixes

These come from reading the code and from the owner's review. Each item says whether it is decided or a target for the next version. The version 2 code is unchanged.

1. **Legacy load types.** `append`, `merge-full` and `merge-incremental` were discarded in favor of `wipeNload` and incremental. `build_merge_clause` is unused legacy code and can be removed. The code infers `wipeNload` only when both `timestamp_expression` and `timestamp_query` are null. In production the two are always set together or both null, so this matches the documented rule. The `load_type` column comment was corrected in `tbl_saphana_source_table.sql` and on the production table (2026-12-16).
2. **Source deletions are not handled by version 2 code.** The incremental append-and-dedup approach never removes deleted source rows. `exclude_deletions` was added to the config to help implement and manage this (section 4.6). A separate, partly finished deletion process exists (section 9).
3. **Incremental load order (reviewed, valid).** Per table, in order:
   1. Read the stored timestamps from the timestamps table and subtract `timestamp_adjustment_minutes`. These feed the `timestamp_expression` filter.
   2. Run `timestamp_query` on the source to get the new timestamps. This happens before the first data read.
   3. Read the filtered rows in batches and append them.
   4. Remove duplicates.
   5. Write the new timestamps from step 2 to the timestamps table. This happens only if everything above succeeded.

   Why it is sound: the new watermark is taken before the read, so a row changed after it is picked up by the next run. A row changed between step 2 and the read is loaded now and again next run, and the duplicate is removed. A failed run leaves the stored timestamps unchanged, so the next run repeats the same window. The watermark comes from source data (the max of the source timestamp columns), not the clock of the Databricks cluster, so clock differences do not matter. The filter uses `>=`, so rows at the boundary are reloaded each run and de-duplicated.

   Weak spots:
   - **Empty source result (no data risk).** If `timestamp_query` returns NULL (for example an empty header table), `write_timestamp_value` stores NULL over the previous values. The next run then has no filter and appends the whole table, and de-duplication drops the older copies. The result is correct. It only costs one extra full read and write, and only when the source query returns NULL, which is rare. Keeping the previous value instead would avoid that. **[Low priority, owner decision: leave as is]**
   - **Late-committed rows.** A row committed in SAP after the watermark moved, but stamped with an earlier time, is missed unless it falls inside the adjustment window. This is the purpose of `timestamp_adjustment_minutes`. 1 minute has worked well in practice. In production, 40 of the 41 incremental tables use 1 minute and `ztuom_wc_group` uses 10. Values of 0 or NULL appear only on `wipeNload` tables, where the setting is not used.
   - **Timestamp format.** The adjustment parses `YYYYMMDD` and `YYYYMMDDHHMMSS` only. A `timestamp_query` that returns a TIMESTAMP-typed value (for example `2026-12-16 14:12:17`) would raise a parsing error.
   - **Tables without a primary key.** De-duplication needs a primary key. An incremental table without one would accumulate duplicates. Checked 2026-12-16: all 41 active incremental tables in `prod_raw.sap` have a primary key constraint.
   - **Rows changing during the paged read.** See item 4.
4. **Paging with LIMIT/OFFSET.** Each batch is a separate query: `ORDER BY <pk> LIMIT n OFFSET m`. Two problems:
   - **Missed rows on a live source.** If rows are inserted, deleted or change key order between batches, later pages shift. A row can be skipped. For an incremental table, a skipped row older than the new watermark is never reloaded. For a `wipeNload` table it is missing until the next run. Duplicates from the same shift are harmless because they are de-duplicated.
   - **Cost.** HANA sorts and discards all earlier rows for every batch, so total work grows with the square of the batch count. One extra empty query runs when the row count is an exact multiple of `batch_size`.

   Options:
   - **A. Single read, no paging.** One JDBC query for the whole filtered result, without `LIMIT/OFFSET` and without `ORDER BY` (the ordering only existed to make paging deterministic). Spark reads the result set as a stream and writes it to Delta, so the table does not have to fit in memory. A single statement sees one consistent snapshot in HANA (to be confirmed for the isolation level in use). This removes both paging problems. The JDBC `fetchsize` option is not the fix. It only sets how many rows the driver fetches per network round trip, which affects speed and memory but not consistency. Limits of this option: the read runs as one task on one connection, so the cluster's other workers sit idle for that table. A failure restarts the table from the beginning. A very long single statement could meet HANA statement timeout or memory limits. Owner decision: not an issue for now. The tables of interest have primary keys, so keyset paging (option B) is available as a fallback if a table does hit a limit.
   - **B. Keyset paging.** `WHERE <pk> > <last key> ORDER BY <pk> LIMIT n`. No offset cost. Composite keys such as `MANDT, BELNR, GJAHR` need an expanded `OR` condition, and the last key of each batch must be read back. It still reads a different snapshot per batch, so rows changing between batches can still be missed, but far less often.
   - **C. Partitioned parallel read.** Spark JDBC with explicit `predicates` (for example key ranges) reads several slices at once. Fastest for the very large tables, but needs per-table configuration, and each slice is its own snapshot.

   Recommendation: option A as the default, tested on a few large tables first. Keep a paged or partitioned read (B or C) for tables where a single read is too slow or hits HANA limits.
5. **Failure handling (reviewed, not changing in version 2).** The goal is that one failing table never stops the others, and that failures are logged and reported. Version 2 stays as is. The changes below are targets for the next version.

   Current behavior:
   - Failures the code catches (`return False`) do not stop the run. This works as intended.
   - Failures it does not catch do stop the run. For example `load_source_table_columns` runs a JDBC query with no `try`. It fails first when the source table is missing or HANA is unreachable. In sequential mode the exception leaves `run_table_syncs`, the outer `except` returns False, and all remaining tables are skipped. In parallel mode `future.result()` re-raises, queued tables in that group are cancelled and later groups never start.
   - A failed table is not visible in the output. It never logs "Sync completed", so `extract_sync_log_segments` discards its segment when the next "Sync started" line appears. The printed metrics list successes only. `sync_rec["error"]` is created as None and never set, so the "Error" column is always empty. The ERROR lines exist in the log file.
   - The task status does not reflect failures. `sync_sap_data_to_raw` returns True after the loop even if tables failed. The notebook then calls Python's `exit(status)` with a bool. In a notebook, the supported ways to set the outcome are raising an exception or `dbutils.notebook.exit`. The value passed to `exit()` has no effect on the task result. Python's `exit(True)` raises `SystemExit(True)`, which is exit code 1, but the last 25 completed runs of all five sync jobs ended `SUCCESS` (checked 2026-12-16). Databricks therefore does not treat it as a failure. `exit(False)` is exit code 0. Only an exception that escapes the notebook fails the task. `sync_sap_data_to_raw` catches every exception in its outer `except`, including the ones that stop the remaining tables (previous points), so in practice the task fails only on an error in its `finally` block (item 7) or in the notebook itself. A table failure, even one that skips the rest of the run, ends with task status `SUCCESS`, no failure email, and the downstream silver job running. Not failing the task matches the decision in point 4 below. Skipping the remaining tables and not reporting the failure do not.
   - The task retries once after 5 minutes, but only when the task fails, which as described above is rare. A retry reruns every table, including full `wipeNload` tables.

   Target design for the next version (not implemented in version 2):
   1. Catch every exception per table in `sync_one_table`. Log `Sync failed for table: <name> | <error>` and set `sync_rec["error"]`. Never let one table end the loop.
   2. Teach the log parser to close a segment on the "Sync failed" line and show the error in the "Error" column.
   3. After all tables are tried, print a summary with counts of succeeded and failed tables.
   4. **Decided: a failed table does not fail the task and does not block the downstream silver job.** The failure must be logged and reported. The task's own failure email only fires when the task fails, so a separate report is needed. **Decided target for the next version:** replace the log file with logging to a table, and send a run summary by email and webhook. The summary status is "Success" or "Completed with Failures", and lists the failed tables with their errors. The detail belongs in the version 3 document.
   5. Retry: **decided: no in-run retry per table.** Since the task no longer fails on a table error, the task-level retry does not apply either. The table is retried by the next scheduled run (hourly for ACCT Hourly, otherwise every 6 hours to daily).
   6. Because the downstream job runs after a partial failure, it works on stale data for the failed tables. The report is the only signal, so it must not be skipped.
6. **`SMALLDECIMAL` mapping (fix for the next version).** The type CASE in `load_source_table_columns` returns `'decimal' || length || ',' || scale || ')'`, which is missing the opening parenthesis. The fix is to return `decimal(length,scale)`. Version 2 keeps the original code. The same bug is in the copy in `deletion_functions.py`. No current table is affected. All 200 active tables have a target in `prod_raw.sap` (checked 2026-12-16), and the old mapping produced invalid DDL, so none of them was created with a `SMALLDECIMAL` column. This is an inference from successful table creation. The HANA column types were not read directly. Columns added later by `mergeSchema` take their type from Spark's JDBC reader, not from this mapping. If HANA reports no scale for a `SMALLDECIMAL` column, the mapping returns NULL and table creation would still fail.
7. **`finally` block** in `sync_sap_data_to_raw` calls `parse_sync_log(file_handler.baseFilename)` outside the `if file_handler` check. It would raise if setup failed before logging was created, for example when the secret scope cannot be read. It also raises when no tables match the job's category and frequency (for example all of them suspended): `source_system_init` returns nothing, the function returns False before logging is set up, and the `finally` block then fails on `file_handler` being None. That run ends with the task failing. Not changing in version 2. It goes away in the next version when the log file is replaced by logging to a table.
8. **Housekeeping order (fix for the next version).** OPTIMIZE and VACUUM run at the start of each table's sync, before the load (section 4.3, step 1). Decided: move them after the load, de-duplication and `post_sync_sql`, and run them only when the load succeeded. A housekeeping failure should be logged as a warning and not fail the table. They should still run before the "Sync completed" log line so the timings stay in the table's log segment. Version 2 keeps the original code.

## 6. Operations and infrastructure

- Compute and schedules: five Databricks jobs, one per category and frequency (section 10).
- Environments: `dev_` and `prod_` catalogs. Production jobs are deployed from the `main` branch of the Azure DevOps repo by a Databricks bundle. **[TBD: dev deployment, other environments]**
- Secrets: scope `saphana-s4p` holds HANA credentials. **[TBD: who manages them, rotation]**
- Network path to HANA (JDBC). **[TBD]**
- Log destination: `s3bucket_log_path` per source system. For `s4p` it is `hilcorp-bi-databricks-logging-prod`, under the prefix `saphana_s4p/`. **[TBD: retention]**
- Source-code packaging: the notebook imports `sap_databricks_sync_sdk.src...`. **[TBD: how this package is deployed]**
- Operational runbook: onboarding a table, re-loading a table, resetting a timestamp, suspending a table. **[TBD]**

## 7. Open questions

1. Cut-off for the "delete would remove nearly all rows" backstop (section 9.5, item 3).
2. Before SAP archiving is enabled: should archived records be deleted in Databricks (section 9.5, item 4)?
3. Should the `gho_imrg_*` detail tables be excluded from deletions like the other detail tables (section 8.4, item 2)?

## 8. Production configuration snapshot (read 2026-12-16, profile PROD)

Source: `prod_data_ingestion_framework` via the Databricks CLI, filtered to `source_type = 'saphana'` and `source_system = 's4p'`. The source-table name in the DDL is `config.saphana_source_table`.

### 8.1 `config.source_system`

One row.

- Target: `prod_raw.sap`.
- Log bucket: `hilcorp-bi-databricks-logging-prod`.
- Special characters: `/` is replaced with `_`.
- Audit columns:
  - `zdtim_created_utc`: `dml_action = insert`, default `current_timestamp()`, not null.
  - `zdtim_updated_utc`: `dml_action = insert,update`, default `current_timestamp()`, not null.
  - `dml_action` was used by the legacy MERGE builder: only entries whose `dml_action` contains "update" were set on update. The current append flow does not use it.

### 8.2 `config.saphana_source_table`

312 rows for `s4p`, one source schema (`SAPHANADB`), `batch_size = 1,000,000` on every row.

| Category | Frequency | Active | Suspended | Of active: incremental | Of active: wipeNload (explicit or inferred) |
|---|---|---|---|---|---|
| ACCT | Hourly | 20 | 0 | 5 | 15 |
| ACCT | IntraDaily | 38 | 10 | 9 | 29 |
| MISC | IntraDaily | 44 | 0 | 5 | 39 |
| PRA | IntraDaily | 48 | 95 | 8 | 40 |
| UOM | IntraDaily | 50 | 7 | 14 | 36 |

Notes on this table:

- Only two frequencies exist: `Hourly` (ACCT only) and `IntraDaily`. Four categories exist: ACCT, MISC, PRA, UOM.
- 112 tables are suspended (mostly PRA, 95). 200 are active. 41 of the active tables are incremental, matching the 41 rows in the timestamps table.
- `sync_order` is only 0, 100, or 200. Most active tables are 100. Detail tables are at 0 (section 8.4, item 3).
- `load_type` is either empty (inferred) or `wipeNload`. Of 312 rows: 41 have a timestamp expression and query and no override (incremental), 123 have neither and no override (inferred `wipeNload`), and 148 have neither and an explicit `wipeNload`. No row combines a timestamp expression with `wipeNload`.
- No table uses `partition_expression`, `filter_expression` or `computed_column`. 69 use `liquid_cluster_expression` (examples show `_AUTO_`). 2 have `post_creation_sql` and 5 have `post_sync_sql`.
- `timestamp_adjustment_minutes`: 1 on 40 of the 41 incremental tables, 10 on `ztuom_wc_group`. `wipeNload` tables have 0, 1 or NULL, which is unused.
- `exclude_deletions`: 7 rows are `true` (all active incremental tables), 111 are NULL, the rest `false`.

Incremental patterns seen:

- **Header-table pattern** (GHO_* item/detail tables, BSEG): `timestamp_expression` is an `exists (...)` subquery on the parent/header table (for example `GHO_IMRG_STD_H`, `BKPF`) with `CREATED_TST >= {_tstmp_token1_} or CHANGED_TST >= {_tstmp_token2_}`. `timestamp_query` takes `max()` of the two header timestamp columns. This picks up child rows when the header changed.
- **Own-column pattern** (EKPO, `/PRA/RD_CRMKT`): predicates on the table's own date or timestamp columns (`CREATIONDATE`, `AEDAT`, `OIU_TIMESTAMP`). `timestamp_query` ends in `from`, so the framework appends the table.

### 8.3 `sync_ts.saphana_s4p_timestamps`

41 rows, all updated as of the read time. The values are strings in two formats: `YYYYMMDD` (date columns such as `CREATIONDATE`) and `YYYYMMDDHHMMSS` (timestamps). `timestamp2` can be empty (single-timestamp tables). One example (`ztuom_wc_group`) was last updated 2026-12-16 13:40 UTC with `timestamp1` of 2026-07-02, so its source data has not changed since July.

### 8.4 Additional observations

1. `/PRA/RD_CRMKT` names its aliases `_tstmp_token_1` and `_tstmp_token_2` instead of `_tstmp_token1_`. This has no effect because the framework reads the result columns by position.
2. `exclude_deletions = true` is set on 7 active incremental tables: `pra_rd_crh`, `pra_rd_crmkt`, `pra_acct_doc`, `acdoca`, `bseg`, `gho_allocres_i`, `gho_noderule_i`. `bseg`, `gho_allocres_i` and `gho_noderule_i` are detail tables whose `timestamp_expression` filters on the master table, so they fit the master-detail exception (section 4.6). The other four filter on their own timestamp columns:
   - `acdoca` (`TIMESTAMP`) and `pra_acct_doc` (`OIU_TIMESTAMP`, `CHANGE_TIMESTAMP`) are ledger-style tables. Deletions at the source are a manual exercise, and they will be handled manually on the Databricks side too.
   - The other three detail tables of the same kind, `gho_imrg_ext`, `gho_imrg_item` and `gho_imrg_std_i` (master `GHO_IMRG_STD_H`), have `exclude_deletions = false`. They would go through the primary-key comparison instead of the master rule. **[TBD: intended, or should they be excluded like the other detail tables?]**
   - `pra_rd_crh` and `pra_rd_crmkt` (`OIU_TIMESTAMP`). Deletions are normal on these tables, so they should not be excluded. The owner will set `exclude_deletions` to false for both. Both were still `true` in production at the last check (2026-12-16).
3. **`sync_order` governs the master-detail relation.** A detail table gets a lower value than its master, so it loads first. Checked 2026-12-16: all six detail tables whose `timestamp_expression` filters on a master have `sync_order` 0, and their masters have 100 (`bseg`/`BKPF`, `gho_allocres_i`/`GHO_ALLOCRES_H`, `gho_imrg_ext`, `gho_imrg_item` and `gho_imrg_std_i`/`GHO_IMRG_STD_H`, `gho_noderule_i`/`GHO_NODERULE_H`). With `max_parallel_tables > 1`, each `sync_order` group finishes before the next starts, so the rule still holds. One table has 200: `oiurv_doc_hdr` (PRA, `wipeNload`). The actual values do not matter, only that each detail table has a lower value than its master. Most other tables are at 100. All but one of the suspended tables are at 0.


## 9. Source-deletion process (work in progress)

Files: `deletion_main.py`, `deletion_functions.py` and `deletion_snippet.py`. The code is partially done. The owner plans to improve it and reuse functions from `dataIngestionFramework.py` once this documentation is finished. The rules it implements are in section 4.6.

### 9.1 What the code does today
1. **Select tables.** `source_system_init` (a modified copy) returns active tables where `load_type` is not `wipeNload` and `exclude_deletions` is not true. Parameters are hard-coded in `deletion_main.py`: catalog `prod_data_ingestion_framework`, `saphana`, `s4p`, category `%`, frequency `%`.
2. **Per table (4 threads), `process_table`:**
   - read the source column metadata from HANA;
   - build the column map against the target table;
   - find the primary key columns, from the source first and from the target as a fallback;
   - `save_pkey_column_data` reads every primary key value from the source, ordered by key, in pages of 10,000,000 rows. It writes them to a Delta table named `<target_catalog>.<target_schema>.<target_table>_pkey_data`. An existing table of that name is dropped first.
   - if the table has no primary key, it logs "No primary key found" and moves on.
3. **Log.** A log file is written and uploaded to the source system's S3 log bucket, as in the main sync.

### 9.2 What is not there yet
- The step that compares the `_pkey_data` snapshot with the target table and deletes target rows missing from the source. A hand-written prototype of this step exists in `deletion_snippet.py` (section 9.5). It is not wired into the Python code.
- The master-detail rule: detail tables without a timestamp get their deletions from the absence of the master record. The code does not reference master tables. Tables marked `exclude_deletions = true` are skipped entirely. The relation is visible today only through `sync_order` (detail lower than master) and the master table named inside `timestamp_expression`. Neither gives the delete step the join keys between detail and master. Adding an explicit master reference and join keys to the config is planned work (section 11).
- Location and cleanup of the `_pkey_data` tables. They are currently created in `prod_raw.sap`, next to the raw tables. **Decided: move them to the schema `prod_raw.sap_sync_pkey`** (one schema per target schema, named `<target_schema>_sync_pkey`). The snapshot can be kept until the next run instead of being dropped, which helps when investigating a delete.
- Metrics for deleted rows. The sync log records `records_deleted` but it is always 0 today.

### 9.3 Duplication with `dataIngestionFramework.py`
These functions in `deletion_functions.py` are copies of, or close variants of, functions in `dataIngestionFramework.py`:

| Function | Difference from the main framework |
|---|---|
| `replace_special_character` | identical |
| `setup_logging` | identical |
| `get_source_system_option` | identical |
| `load_source_table_columns` | identical, including the `SMALLDECIMAL` type-mapping bug |
| `load_target_table_cluster_columns` | identical |
| `load_target_table_columns` | identical |
| `get_tgt_tbl_pkey_cols`, `get_src_tbl_pkey_cols` | identical |
| `upload_logfile_to_s3` | identical |
| `source_system_init` | adds `load_type` and `exclude_deletions` filters to the query |
| `build_column_map` | loads the target columns inside the function instead of taking them as an argument. It also has no error handling, but unpersists in a `finally` block. |
| `get_operation_metrics_on_delta_table` | takes a `data` dict with `load_type` instead of an optional operation filter |

### 9.4 Issues spotted in the draft
1. `deletion_main.py` has no imports. It appears to rely on the functions being loaded into the same notebook session. `process_table` and `save_pkey_column_data` use a global `jdbc_options` that only exists if `deletion_main.py` has run.
2. `executor.map(...)` results are never read, so an exception in any table's thread is silently dropped.
3. `if len(pk_key_columns) >= 0` is always true. The intent was probably `> 0`.
4. The parallelism (4), page size (10,000,000) and run parameters are hard-coded. The main sync takes them as job parameters.
5. The final S3 upload indexes `df_sync_collection[0]`, which fails when no tables are returned. `source_system_init` returns None in that case.
6. Paging with `LIMIT/OFFSET` over the whole key set is slow on large tables and can skip keys without an error. Section 9.5, item 3 replaces it with a single-query key read.
7. Dropping and recreating `_pkey_data` on each run leaves a partial snapshot if a run fails halfway. Section 9.5, item 3 covers the fix (write under a temporary name, publish when complete).

### 9.5 Delete step prototype (`deletion_snippet.py`)
A notebook `%sql` cell that uses Databricks SQL scripting. It is written for one table, `prod_raw.sap.gho_dm_event`, with primary key `MANDT, EVENT_ID`, and compares it with `gho_dm_event_pkey_data`.

Steps:
1. Count rows in the target (`tgt_cnt`) and in the key snapshot (`pkey_cnt`).
2. Compute `pct_diff = abs(tgt_cnt - pkey_cnt) * 100 / tgt_cnt`.
3. Safety guard: if `pkey_cnt = 0`, the target is empty, or `pct_diff` is above `threshold_pct` (default 5.0), raise `SQLSTATE 45000` with a message. The job task fails and nothing is deleted.
4. Otherwise run `DELETE FROM target WHERE NOT EXISTS (matching key in the snapshot)`.
5. Return a one-row summary: row counts before and after, threshold, `diff_pct`, rows deleted.

The guard protects against an incomplete key snapshot (for example a failed or truncated read from HANA) wiping the target table. **Decided: this target-vs-snapshot guard is replaced in the next version** by the snapshot completeness check and the backstop in item 3 below. Steps 1 to 3 above describe the prototype only.

Points to settle before turning the prototype into code:
1. **Hard-coded table and keys.** The table name and the key join are literal. The Python version would build them from the primary key columns already found by `process_table`.
2. **Race with the incremental load.** Rows appended to the target after the key snapshot was taken are not in the snapshot, so the delete would remove them. The run order (section 9.6) avoids this inside one job: the load finishes before the key snapshot is taken. A second job loading the same table while the deletion runs is ruled out by the job design (section 9.6).
3. **Guard: snapshot completeness check (proposed by owner, replaces the target-vs-snapshot count guard).** After the `_pkey_data` table is loaded, compare its row count with a `select count(*)` on the source table in HANA, taken right before the key read. If the snapshot is not short by more than the tolerance, proceed with the delete. Otherwise delete the `_pkey_data` table, skip the delete for that table and report it. This checks the actual risk, an incomplete snapshot, and does not block legitimate large deletes, because a real deletion lowers both counts.
   - **When to count: right before the key read starts (owner's choice).** Rows can change at the source between the count and the read. Counting first puts the common change, new rows, on the harmless side: they make the snapshot larger than the count. Only rows deleted during the read make the snapshot smaller, and deletions are much rarer than inserts. Counting after the read would do the opposite: every row inserted during the read would make the snapshot look short.
   - **Check.** Proceed when `snapshot rows >= source count - tolerance`. A snapshot larger than the count passes. **Decided tolerance: 10% of the source count**, so proceed when `snapshot rows >= 0.9 × source count`. A snapshot missing less than 10% of its keys still passes, and those rows would be deleted. The check is therefore a backstop for large failures, such as a read that stopped early. The error detection and single-query read below are what prevent small gaps.
   - **Exact alternative.** With a single-query key read, the count can come from the same statement, for example `select <pk columns>, count(*) over () as src_cnt from ...`. Both come from one snapshot, so the check becomes exact (`rows written = src_cnt`) and needs no tolerance. The cost is one extra column per row in the transfer.
   - **Reuse the version 3 source count (re-evaluated against `version3/`).** Version 3 already runs `select count(*)` on the source table before each data read and stores it as `src_table_record_count`. It also stores `tgt_table_record_count` after load, de-duplication and `post_sync_sql`, and the log parser reports both. The source count is taken earlier than the key read, not right before it. That only widens the gap the owner's choice already accepts: rows inserted in between make the snapshot larger (harmless), and rows deleted in between make it smaller by real deletions, which are small next to the 10% tolerance. So the existing count can serve as the guard's source count, with no extra HANA query. Two conditions: run the key read only for tables whose load succeeded in the same run, and treat a missing count as "skip". `init_sync_rec` defaults the count to 0, and with 0 the check `snapshot >= 0.9 × 0` would always pass.
   - **Expected-delete backstop from the same counts (proposed).** If the snapshot is complete and the keys join, the delete removes about `tgt_table_record_count - snapshot rows`. Comparing the anti-join count with that expected number, instead of with a fixed 90% cut-off, catches the key mismatch (the anti-join then equals the whole target) and also flags a delete that is much larger than the counts explain.
   - **Skip tables with nothing to delete (proposed).** When `tgt_table_record_count <= src_table_record_count` after the load, there is likely nothing to delete, and the key read can be skipped. Inserts and deletes at the source in the same window can cancel out, so a periodic full key comparison is still needed. **[TBD: whether to skip, and how often to run the full comparison]**
   - **Single-query key read.** Paging with `LIMIT/OFFSET` can skip keys without raising an error, so the key read uses one query.
   - **Detect errors and publish only complete snapshots.** Each table's key read is checked for errors (the draft drops them, section 9.4). Write the snapshot under a temporary name and rename it when complete, so a crash leaves no partial snapshot.
   - **Missing or empty snapshot means skip.** The delete step must never treat a missing snapshot as "all keys deleted".
   - **What the check does not catch.** A key mismatch between snapshot and target, for example different column names after special-character substitution, or different types or padding on key columns. The counts match, but no keys join, and the delete removes every row. **Decided: add a backstop.** Before deleting, count the rows the delete would remove (the same anti-join as the delete). If it would remove all or nearly all rows of the target, skip the delete for that table and report it. **[TBD: the cut-off, for example 90% of the target]**
4. **Open: SAP archiving.** An archiving run in SAP deletes large volumes from the source on purpose. The completeness check passes it, because the source count drops too, so the raw layer mirrors it. Archiving is not yet enabled on the HANA side, so this does not apply today. **[TBD: decide whether archived records should be deleted in Databricks before archiving is enabled]**
5. **Duplicates in the target.** The target can hold duplicate keys until the sync's de-duplication step has run. They do not affect the delete or the completeness check, which compares the snapshot with the source, not with the target. They would inflate the backstop's count of rows to delete, so run deletion after a sync and de-duplication have finished, as the run order already does (section 9.6).
6. **Result reporting.** The summary is returned as a result set. The framework's log parser reads only the sync log, so `rows_deleted` would have to be written to the log (and to `records_deleted`) to show in the run metrics.
7. **Snapshot retention.** In the next version, snapshots live in `prod_raw.sap_sync_pkey` and are kept until the next run replaces them (see 9.2).

### 9.6 Run order and notebook setup
Within one job run, the steps run in this order:

1. **Load data** from the source tables (`sap2databricks_raw_layer_main.py`, section 4).
2. **Load primary keys.** Count the source rows, load the primary keys from the source into `<target_table>_pkey_data` (`deletion_main.py`, section 9.1), then run the completeness check (section 9.5, item 3). In the next version the snapshots go to `prod_raw.sap_sync_pkey`.
3. **Delete** target rows whose primary key is not in the key snapshot (`deletion_snippet.py`, section 9.5).

Why this order is safe:
- A source row inserted after the data load but before the key read is in the snapshot and missing from the target. The delete ignores it, and the next incremental load picks it up.
- A source row deleted after the data load is removed by step 3 as expected.
- The target holds no rows newer than the snapshot, so step 3 cannot delete a row it has just loaded.

Intended job design (the current production jobs differ, see section 10.3):
- One Databricks job exists per `data_sync_category` and `data_sync_frequency` combination. It contains the load and the deletion as two tasks, so both cover the same set of tables.
- Databricks holds a second instance of a job back while one is running. A load and a deletion on the same table therefore cannot overlap.
- Each config row has exactly one category and one frequency, so a table belongs to one job only. Two different jobs cannot touch the same table.

Gaps:
- The behavior above relies on the job's maximum concurrent runs being 1 with queueing enabled. The production sync jobs have both settings (section 10.1). They do not yet contain a primary-key or deletion task (section 10.3).
- `deletion_main.py` hard-codes category `%` and frequency `%`. Inside the job, the deletion task should receive the same category and frequency parameters as the load task, as `sap2databricks_raw_layer_main.py` does through widgets.
- The notebooks share state only through the `_pkey_data` tables.

## 10. Production jobs (read 2026-12-16, profile PROD)

### 10.1 Sync jobs: `[prod] Sync SAP ...`
Five jobs, one per category and frequency. All run the same notebook, `sap_databricks_sync_sdk/src/sap2databricks_raw_layer_main`, from Git (Azure DevOps repo `data-engineering`, branch `main`). They are deployed by a Databricks bundle (`edit_mode = UI_LOCKED`) and run as a service principal.

| Job | Job ID | Category / frequency | Schedule (CST) | `max_parallel_tables` | Downstream job |
|---|---|---|---|---|---|
| `[prod] Sync SAP ACCT Hourly data to prod_raw catalog` | 670290329096867 | ACCT / Hourly | hourly, 06:00 to 18:00 | 4 | `[prod]_sap_acct` |
| `[prod] Sync SAP ACCT data to prod_raw catalog` | 518331446621939 | ACCT / IntraDaily | 20:00 | not set (1) | `[prod]_sap_acct` |
| `[prod] Sync SAP Miscellaneous data to prod_raw catalog` | 325631696091939 | MISC / IntraDaily | 17:00 | not set (1) | `[prod]_sap_misc` |
| `[prod] Sync SAP PRA data to prod_raw catalog` | 288822193020525 | PRA / IntraDaily | 19:00 | not set (1) | `[prod]_sap_pra` |
| `[prod] Sync SAP UOM data to prod_raw catalog` | 791102779950036 | UOM / IntraDaily | every 6 hours (00, 06, 12, 18) | not set (1) | `[prod]_sap_uom` |

Common settings:
- Parameters: `catalog_name = prod_data_ingestion_framework`, `source_type = saphana`, `source_system = s4p`, plus the category and frequency.
- Concurrency: `max_concurrent_runs = 1` with `queue` enabled, so a second run waits for the first.
- Retry: one retry, 5 minutes apart. No timeout.
- Alerts: failure email to `jshelat@hilcorp.com` and a failure webhook.
- Library: the SAP HANA JDBC driver `ngdbc.jar`, from `/Volumes/prod_data_ingestion_framework/config/object_repo/`.
- Compute: a job cluster per job, runtime 17.3, autoscaling 1 to 10 workers, `r6idn.2xlarge` nodes, spot with fallback, IO cache enabled.

The downstream job runs only when the sync task succeeds. The two ACCT jobs, hourly and IntraDaily, both start `[prod]_sap_acct`. The hourly job also runs a Datasphere task, `Run_DS_POLOG`, before `Run_ACCT_Hourly`.

### 10.2 Other related jobs
- `Sync SAP - Load Primary Key Data` (ID 316788015607554): runs daily at 23:44 (America/Chicago). One task runs the workspace notebook `/Workspace/Users/jshelat@hilcorp.com/LoadPKeyRecords` on an existing all-purpose cluster. It is not in Git, not part of the bundle, and has no category or frequency parameters. Max concurrent runs 1, queue enabled, one retry after 15 minutes. It is not integrated with the framework in version 2. Integrating the key load into the next code iteration is part of planned work item 1 (section 11).
- `[prod]_sap_acct`, `_pra`, `_uom`, `_misc`: downstream jobs started by the sync jobs. Out of scope for this document.
- Many other jobs match "SAP" (for example `[prod] SAP Financial Load`, `[prod] SAP Materials Load`, `[prod] SAP CDH Enertia Load`, `[prod]_sap_column_comments`). They were not reviewed.

### 10.3 Difference from the intended design
The intended design is a single job per category and frequency, with the load, primary-key load and deletion as sequential tasks (section 9.6). Production today:
- The sync jobs contain only the load task and a downstream job.
- The primary-key load is a separate nightly job at 23:44. It runs after all the sync jobs' scheduled times, but only because of its schedule, with no dependency. It covers all categories and frequencies.
- No job runs the delete step. It is run manually.
- The key-load notebook lives in a personal workspace folder, not in Git.

The no-overlap argument in 9.6 holds for the sync jobs. It will hold for deletion only when the deletion becomes a task in the same job as the load, or is otherwise made to wait for the load. Moving the key load and the delete into the repository and into each sync job is planned for the next code iteration (section 11).

## 11. Planned work

The version 2 code stays as it is. All items below are for the next version and not started.

1. **Build the delete step into `dataIngestionFramework.py`.** Today it is run manually (`deletion_snippet.py`). The goal is to reuse the framework's existing functions instead of the copies in `deletion_functions.py` (section 9.3), and to cover the points in sections 9.4 and 9.5 (parameterized table and keys, single-query key read, snapshots in `prod_raw.sap_sync_pkey` published only when complete, snapshot completeness check against the source row count, a stop when the delete would remove nearly all rows, logging of deleted rows, parameters for category and frequency). The primary-key load and the delete would then run as tasks in each sync job (section 10.3).
2. **Failure handling** (section 5, item 5). Decided: a failed table is caught, logged and reported, and never fails the task or blocks the silver job. No in-run retry. In the next version, replace the log file with logging to a table, and send a run summary ("Success" or "Completed with Failures") by email and webhook.
3. **Replace LIMIT/OFFSET paging** (section 5, item 4), after trying a single read on a few large tables.
4. **Explicit master-detail configuration.** Add a master reference and the join keys between detail and master to the config, so the delete step can remove detail rows whose master no longer exists (section 9.2). Today the relation is implied only by `sync_order` and the master named inside `timestamp_expression`.
5. **`SMALLDECIMAL` type mapping fix** (section 5, item 6). Make the mapping in `load_source_table_columns` return `decimal(length,scale)`. The copy in `deletion_functions.py` goes away when the delete step reuses the framework function (item 1).
6. **Run OPTIMIZE and VACUUM after the load** (section 5, item 8). Run `run_housekeeping_tasks` after the load, de-duplication and `post_sync_sql`, and only when the load succeeded. Log a housekeeping failure as a warning.
7. **Version 3 documentation**, once the code is added, as a separate document.

## 12. Work done on version 2 (2026-12-16)

Changes made:

| Change | Where | Status |
|---|---|---|
| `SMALLDECIMAL` type mapping fixed to `decimal(length,scale)` | `version2/dataIngestionFramework.py`, `load_source_table_columns` | Edited. Not compile-tested (no Python in this environment). Not deployed. |
| OPTIMIZE and VACUUM moved to after the load, only on success. A housekeeping failure is logged as a warning. | `version2/dataIngestionFramework.py`, `sync_one_table` | Edited. Not compile-tested. Not deployed. |
| `load_type` column comment rewritten (legacy values removed) | `version2/tbl_saphana_source_table.sql` and `prod_data_ingestion_framework.config.saphana_source_table` | Applied to production with `ALTER TABLE ... ALTER COLUMN load_type COMMENT`, verified by reading it back. |
| This document | `docs/version2_project_summary.md` | Draft. |

No other version 2 code is changed. Everything else in this document is either decided for the next version (section 11) or still open.

Pending owner approval:
- Config fix for `gho_imrg_std_i` `timestamp_expression` (section 8.4, item 1), followed by a one-time reload. Not applied.

Open items, marked **[TBD]** in the text:
- Whether deletions are normal on `pra_rd_crh` and `pra_rd_crmkt` (SAP SME, section 8.4).
- Whether `oiurv_doc_hdr` (`sync_order` 200) is a master table (section 8.4).
- Explicit master reference and join keys in the config for the delete step (section 9.2).
- Tolerance for the snapshot completeness check, and a stop when a delete would remove nearly all rows (section 9.5).
- Whether SAP archiving deletions should be mirrored (section 9.5).
- Operations items: dev deployment, secrets, network path, log retention, package deployment, runbook (section 6).
- Open questions in section 7.

Verification needed before deploying the two code edits: run them through the normal deployment path and one dev sync, and confirm that OPTIMIZE and VACUUM times still appear in the printed metrics.

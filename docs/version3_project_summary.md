# Data Ingestion Framework (DIF) - Version 3

Status: DRAFT. Based on the code in `version3/` (read 2026-12-16; static QA review added the same day, sections 3.7 to 3.14). Version 2 is documented separately in `version2_project_summary.md`; this document describes version 3 mainly by how it differs.

The version 3 configuration tables live in `bi_test.db_jobctl`. That catalog is not accessible from the PROD workspace. It is accessible from the Dev workspace (`hilcorp-ops-dev`, CLI profile `DEV`), which is the test environment for version 3 fixes. The Dev configuration rows are summarised in section 1.1 of `version3_fix_plan.md`. The metadata query templates in `source_system` have not been reviewed yet.

## 1. Files in `version3/`

| File | Role |
|---|---|
| `sap2databricks_raw_layer_main.py` | Notebook entry point. Reads the widgets and calls `sync_sap_data_to_raw`. |
| `dataIngestionFramework.py` | Library (~2,230 lines). All sync logic. |
| `tbl_source_system.sql` | DDL: `bi_test.db_jobctl.source_system` |
| `tbl_saphana_source_table.sql` | DDL: `bi_test.db_jobctl.saphana_source_table` |
| `tbl_saphana_s4p_timestamps.sql` | DDL: `bi_test.db_jobctl.saphana_s4p_timestamps` |

There is no deletion code in version 3.

## 2. What changed from version 2

### 2.1 Configuration
- **One config location.** The `catalog_name` parameter is now a catalog and schema (`dif_config_catalog_schema`, default `bi_test.db_jobctl`). `source_system` and `<source_type>_source_table` are read from it directly, instead of from `<catalog>.config`.
- **Metadata queries moved from code to config.** `source_system` has six new columns that hold SQL templates. The code fills in `{source_schema}`, `{source_table}`, `{target_catalog}`, `{target_schema}` and `{target_table}` with Python `str.format`:

  | Column | Used by | Replaces in version 2 |
  |---|---|---|
  | `source_table_metadata_query` | `load_source_table_columns` | The hard-coded HANA query on `sys.table_columns`, including the HANA-to-Spark type mapping |
  | `source_table_comment_query` | `add_target_table_comments` | The `DD02T` table comment query |
  | `source_table_column_comment_query` | `add_target_table_column_tags` | The `DD03VT` query for `ROLLNAME`, `DOMNAME`, `CHECKTABLE` |
  | `target_table_metadata_query` | `load_target_table_columns` | The `information_schema` column and primary key query |
  | `target_table_exists_query` | `check_and_create_target_table`, `vacuum_and_optimize` | `if_target_table_exists` |
  | `target_table_pkey_exists_query` | `check_and_create_target_table` | `if_target_table_pkey_exists` |

  This makes the engine independent of the source type: a new source needs new query rows, not new code. The type mapping now lives in config, so the version 2 `SMALLDECIMAL` fix has to be applied to the config row. Checked 2026-12-17: the Dev `source_table_metadata_query` maps `SMALLDECIMAL` to `decimal(length,scale)`; the query was validated in Dev runs `867483527408083` and `788469433660518`.
- **Timestamps table location** comes from the new `dif_timestamps_catalog_schema` column. The table is no longer created automatically (`create_timestamps_table` is commented out), so it must be created from `tbl_saphana_s4p_timestamps.sql`.
- **`dif_logs_catalog_schema`** is new and read by `source_system_init`, but not used anywhere. It looks like the placeholder for logging to a table.
- **`special_character_substitution` is removed.** Column names are kept as in SAP (for example `/SAPF15/STATUS`) and quoted with backticks in Databricks and double quotes in HANA. The code still checks the old column's JSON in `sync_sap_data_to_raw`; that check now always passes.
- **DDL differences.** `saphana_source_table` has no primary key constraint, no `NOT NULL` columns and no table comment. The `load_type` column comment still lists the legacy values. `source_system` has no comments on the new columns.

### 2.2 Code structure
- **`exec_query` wrapper.** All Spark SQL and JDBC calls go through `exec_query`, which logs the error and returns `None` instead of raising.
- **Column-list helpers.** The version 2 builders (`build_select_list`, `build_join_clause`, `build_merge_clause` and others) are replaced by one generic `build_column_clause` and a family of `get_*_columns_as_list` and `get_*_columns_as_join` helpers. The legacy MERGE code is gone.
- **Audit columns in the column map.** `dml_action` from `audit_columns` is joined into the column map, and the helpers use it to tell audit columns apart from source columns.
- **Logger is optional.** Functions take `lg=None` and fall back to `print`.

### 2.3 Load flow per table
1. `vacuum_and_optimize` (OPTIMIZE, then `VACUUM ... RETAIN 24 HOURS`). Runs **before** the load, as in version 2 before the fix.
2. Validate `computed_column` JSON.
3. Read source column metadata (config query).
4. Create the target if missing: create table and set Delta properties, add the table comment, add column tags, run `post_creation_sql`, add computed columns, add audit columns, write an empty timestamps row for incremental tables. Add the primary key if missing.
5. Load target columns, join `dml_action` from `audit_columns`, build the column map.
6. Read and adjust stored timestamps, read new source timestamps.
7. `sync_table_data`: count all rows of the source table (new metric `src_table_record_count`), truncate for `wipeNload`, then the same `LIMIT/OFFSET` read loop as version 2.
8. Write the new timestamps.
9. `sync_liquid_cluster` (new, every run, see 3.2).
10. `dedup_target_table` (see 3.1).
11. `post_sync_sql`.
12. Count target rows (new metric `tgt_table_record_count`) and log the Sync Summary.

Removed compared with version 2: applying `partition_expression` after the first load (the write still uses `partitionBy`), and the parallel table loads (`max_parallel_tables`). Version 3 loads tables one at a time.

### 2.4 Failure handling
- `load_data_from_source_system` catches every exception, so a failed table no longer stops the run. This matches the version 2 decision.
- The error from that outer `except` is printed, not logged, so it is not in the log file. `sync_rec["error"]` is still never set.
- **Fixed 2026-12-16 (commit `98da7b8`, fix plan items 1.1, 1.2 and 1.5):** the outer error is logged and stored in `sync_rec["error"]` with the failing step, the Sync Summary is logged for failed tables too, the run returns False when any table fails, and the `finally` block parses the log only when logging was set up. The bullets below describe the baseline.
- `sync_sap_data_to_raw` still returns True after the loop, and the `finally` block still calls `parse_sync_log` outside the `if file_handler` check. The job therefore never sees failed tables (see 3.8). When `file_handler` is `None`, for example on the "No tables found" path (line 1905) or when the secret lookup fails, line 1956 raises `AttributeError`. That exception replaces the intended `return False`, so the run fails with an unrelated error.

### 2.5 Run summary
The Sync Summary has more fields: source and target table names, all four timestamps, the filter expression, source and target row counts, and post-sync SQL time and rows. The source and target counts are a starting point for the deletion completeness check discussed for the next version.

## 3. Issues found

### 3.1 Critical: de-duplication keeps the oldest row
`dedup_target_table` builds the window as `ROW_NUMBER() OVER (PARTITION BY <pk> ORDER BY {audit_columns} DESC)`. `audit_columns` comes from `get_audit_columns_as_list(..., dml_op="insert")`, whose filter `dml_action rlike '\binsert\b'` matches both `insert` and `insert,update`. The result is `ORDER BY tgt.zdtim_created_utc, tgt.zdtim_updated_utc DESC`, and `DESC` applies only to the last column. Rows are ordered by `zdtim_created_utc` ascending, so `rn = 1` is the **oldest** copy, and the newer copies are deleted. For incremental tables this keeps stale data and throws away every change. Version 2 ordered by the first audit column descending.

Fix: order by `zdtim_created_utc DESC` only, or put `DESC` on each column.

**Status: fixed and tested (2026-12-16, commit `12ab5a1`, fix plan item 2.1, decision D3).** `dedup_target_table` was rewritten: it keeps the newest copy per key by `zdtim_created_utc` and deletes only older copies.

### 3.2 High: `_AUTO_` liquid clustering never applies
`sync_liquid_cluster` wraps every name in backticks before it compares, so `_AUTO_` becomes `` `_AUTO_` `` and the `== "_AUTO_"` test is never true. The code then runs `ALTER TABLE ... CLUSTER BY (`_AUTO_`)`, which fails because there is no such column. The error is logged and ignored. In production, the tables configured with `_AUTO_` (69 tables use `liquid_cluster_expression`) would not get automatic clustering under version 3.

Separately, a table with no `liquid_cluster_expression` now gets `CLUSTER BY NONE` followed by `CLUSTER BY AUTO` on every run. Version 2 left such tables unclustered. Owner decision (2026-12-16, D6): tables with no expression use automatic clustering, the same as `_AUTO_`. Version 3 sets `CLUSTER BY AUTO` once, without `CLUSTER BY NONE` first, and makes no change on later runs. Automatic clustering relies on predictive optimization to choose the keys; it is enabled (inherited from the `hilcorp` metastore) for `bi_test` and `prod_raw.sap`.

Syntax: the owner noted that `CLUSTER BY (AUTO)` is the correct syntax. The Databricks documentation gives `CLUSTER BY AUTO` without parentheses ([Use automatic liquid clustering](https://docs.databricks.com/aws/en/tables/automatic-liquid-clustering)). In the grammar `CLUSTER BY { ( column_name [, ...] ) | AUTO | NONE }`, a value in parentheses is a column list, so `CLUSTER BY (AUTO)` would most likely be read as clustering on a column named `AUTO`. Version 2 and the first branch of `sync_liquid_cluster` already generate `CLUSTER BY AUTO`. The defect is only that `_AUTO_` never reaches that branch. Confirmed 2026-12-16 on a scratch table (decision D6): `CLUSTER BY AUTO`, without parentheses.

Config: in Dev, `bkpf` had `liquid_cluster_expression = '_ATUO_'`, a typo for `_AUTO_`. Version 3 treated it as a column name, so `CLUSTER BY` failed, and `vacuum_and_optimize` ran `OPTIMIZE FULL` on every sync. The owner corrected the Dev row on 2026-12-16. The code still does not validate the value, so a similar typo would fail the same way. Checked 2026-12-16, see the next sentence. Production read 2026-12-16: 82 rows use `_AUTO_` and 2 use explicit columns (`pra_acct_doc`, `ztuom_wc_group`); no other values.

**Status: fixed and tested (2026-12-16, commits `12ab5a1` and `1bf8feb`, fix plan item 3.2, decision D6).** `CLUSTER BY AUTO` is confirmed on a scratch table and is used for `_AUTO_` (any case). The clustering is changed only when it differs from the config. Tables with no expression are switched to `CLUSTER BY AUTO` (commit `0fd7a7a`, decision D6 confirmed by the owner; Dev scratch test, run `517893741006329`). Validating values such as `_ATUO_` is fix plan item 3.5: skipped on 2026-12-17, reopened on 2026-12-21 (owner, option A). **Fixed and tested (2026-12-21, commit `34e5b82`, fix plan item 3.5, Dev run `58539018475676`):** before `ALTER TABLE ... CLUSTER BY (...)`, `sync_liquid_cluster` checks the list against the target table's columns (exists, supported type, at most 4 keys, no repeats or empty entries) and does not apply an invalid list. The table still completes (D2), but every clustering problem, including a failed `ALTER`, is now a warning in `sync_rec["warnings"]`, the Sync Summary and the "Warnings" column of the parsed run summary.

### 3.3 High: `post_creation_sql` runs against HANA
`exec_query` decides where a query runs from its `jdbc_option` argument. A non-empty dict sends the query to HANA over JDBC. `None` or `{}` runs it with `spark.sql` in Databricks.

Reviewed again on 2026-12-16. `check_and_create_target_table` calls `exec_query(dif_spark, jdbc_options, df_tbl2sync.post_creation_sql, lg)`. Its `jdbc_options` comes from `load_data_from_source_system`, which receives the HANA connection options built by `get_source_system_option` in `sync_sap_data_to_raw`. The value is therefore never empty at this call. The Databricks SQL in `post_creation_sql` goes to HANA and fails there. The error is logged and ignored. Version 2 ran it with `spark.sql`.

Fix: pass `{}` (or `None`) at this call, as the other Databricks-side calls do. The two calls just above it, `add_target_table_comments` and `add_target_table_column_tags`, correctly keep `jdbc_options`, because they read the comments from HANA.

**Status: fixed and tested (2026-12-17, commit `2c656f2`, fix plan item 3.1).** `post_creation_sql` runs with `spark.sql`. Dev run `409911652154752`: creating `bi_test.db_jobctl.acdoca` ran its `add primary key` statement in Databricks, and the key columns match.

### 3.4 High: one failed table hides all later tables in the summary
`extract_sync_log_segments` now returns as soon as it sees a "Sync started" line while the previous table's segment is still open. A failed table never logs "Sync completed", so the parser stops there and every table after it is missing from the printed metrics. Version 2 dropped only the failed table's segment.

A table skipped by the `continue` for invalid `computed_column` JSON in `sync_sap_data_to_raw` also never logs "Sync completed", so it triggers the same problem.

**Status: fixed and tested (2026-12-16, commit `98da7b8`, fix plan item 1.3).**

### 3.5 Medium: errors swallowed by `exec_query`
Because `exec_query` returns `None` instead of raising, some failures go unnoticed:
- `create_target_table` ignores the result of `CREATE TABLE` and returns True. The next step fails later with a less clear message.
- A failed `TRUNCATE` for a `wipeNload` table is ignored, so the new rows are appended on top of the old ones. De-duplication cleans this up only if the table has a primary key (and see 3.1).
- `set_target_table_properties`, the comment and tag steps, `sync_liquid_cluster` and `post_sync_sql` all ignore failures.

**Status: fixed and tested (2026-12-16, commit `98da7b8`, fix plan item 1.4; marked tested 2026-12-17).** `CREATE TABLE`, `TRUNCATE`, source reads and counts, the timestamp MERGE and the target count now raise on error. Per decision D2, properties, comments, tags, clustering and post-sync SQL still log and continue. Failed `TRUNCATE` fixed and tested (2026-12-17, commit `a2c0e38`, fix plan item 2.3, Dev run `903960112237571`): the table stops before any rows are written, and the error names the step (`sync_table_data (truncate target table): ...`).

### 3.6 Medium: column names change for existing tables
Version 2 replaced `/` with `_` in column names. Version 3 keeps the SAP names. Run against the existing `prod_raw.sap` tables, the column map would not match columns such as `/SAPF15/STATUS` to `_SAPF15_STATUS`. Those source columns would be reported as missing from the target and not loaded, and the existing target columns would be NULL for new rows.

**Status: pre-deployment to-do.** The affected `prod_raw.sap` columns will be renamed to the SAP names before version 3 is deployed. Tracked as fix plan item 6.1 (not started; owner: not yet).

Sections 3.7 to 3.14 come from a static QA review of `version3/` on 2026-12-16. Nothing was run, because the code needs Databricks and the HANA connection. Items marked "verify" need a test on a scratch table. Line numbers refer to `version3/dataIngestionFramework.py`.

### 3.7 High: partitioned tables likely fail on every load (verify)
- `create_target_table` creates the table without `PARTITIONED BY`, but `sync_table_data` appends with `.partitionBy(partition_expression)` (line 1285). Spark rejects an append whose partitioning differs from the existing table's ("Specified partitioning does not match that of the existing table").
- `partitionBy("A, B")` treats a multi-column expression as one column name.
- `sync_liquid_cluster` runs `CLUSTER BY AUTO` on every table without a cluster expression, partitioned ones included. Databricks does not allow clustering and partitioning on the same table, so that step fails (logged and ignored).

Impact depends on how many config rows set `partition_expression`. Read 2026-12-16: 0 rows in Dev and 0 of 348 in production.

**Status: fixed (2026-12-16, commit `12ab5a1`, fix plan item 3.3, decision D4).** Partitioning is not supported: `partition_expression` is ignored with a warning and writes are unpartitioned. Not exercised with a partitioned table, because none exists.

### 3.8 High: a run never reports failed tables to the job
- `sync_sap_data_to_raw` returns `True` after the loop no matter how many tables failed (line 1943).
- The notebook calls `exit(status)`. In plain Python, `exit(True)` exits with code 1 and `exit(False)` with code 0, the reverse of the intent. How Databricks reports this is worth checking.

Fix: raise an exception when any table failed, or use `dbutils.notebook.exit()`.

**Status: fixed and tested (2026-12-16, commit `98da7b8`, fix plan item 1.1).** All tables still run; the notebook then raises `RuntimeError` if any table failed or the run could not start. The error message is generic; the cause is in the notebook output.

### 3.9 Medium: de-duplication can delete every copy of a key
The `DELETE` in `dedup_target_table` (line 1598) matches on primary key plus audit timestamps. If the `rn = 1` row and an `rn > 1` row have the same timestamps, both are deleted. Rows written in the same commit get the same `current_timestamp()`, so this happens when a key appears twice in one batch. The fix for 3.1 does not fix this. It needs a unique row identifier or a rewrite of the delete step.

**Status: fixed and tested (2026-12-16, commit `12ab5a1`, fix plan item 2.1, decision D3).** Copies that share the newest timestamp are kept and logged as ties, so a key never loses all its rows (Dev scratch test, run `202632547882728`).

### 3.10 Medium: `OPTIMIZE ... FULL` runs on every sync
`vacuum_and_optimize` (line 1513) runs `OPTIMIZE ... FULL` on every run for tables with explicit cluster keys. FULL forces a recluster of all records ([Databricks docs](https://docs.databricks.com/gcp/en/tables/operations/optimize)), which is expensive for IntraDaily runs. Version 2 has the same code.

Recommendation (2026-12-16, fix plan item 4.1): run `OPTIMIZE ... FULL` only in the sync where `sync_liquid_cluster` changed the cluster keys, and plain `OPTIMIZE` otherwise. Plain `OPTIMIZE` on a liquid-clustered table clusters only data that is not yet clustered, so FULL is needed only when existing data was laid out by different keys. Predictive optimization is enabled for `bi_test` and `prod_raw.sap`, so Databricks also runs `OPTIMIZE` and `VACUUM` on these managed tables on its own; the per-sync housekeeping could later become optional. In production only `pra_acct_doc` and `ztuom_wc_group` have explicit keys, so today the cost falls mainly on `pra_acct_doc` (15.3 billion rows in Dev).

**Status: fixed and tested (2026-12-17, commit `a1acfc1`, fix plan item 4.1, option 1 chosen by the owner).** `OPTIMIZE ... FULL` runs only in the sync where `sync_liquid_cluster` changed the cluster keys; otherwise plain `OPTIMIZE` runs. Dev run `126359817218016`: scratch-table checks passed, and two MISC syncs ran plain `OPTIMIZE` on `tj30` (Delta history `isFull = false`, previously `true` on every sync). Not yet run on `pra_acct_doc`.

### 3.11 Medium: de-duplication scans the whole table every run
`ROW_NUMBER()` in `dedup_target_table` runs over every row of the target table, not only the keys loaded in this run. This is costly on large SAP tables.

**Status: reversed (2026-12-17, commit `0ba3082`, fix plan item 2.5, owner request).** De-dup checks the whole table on every run again, as in version 2 but without its cluster-column join, so a failed de-dup is repaired by the next run. Dev run `657543865840613`: whole-table de-dup took 6.55 minutes on `bseg` (392M rows) and 0.14 minutes on `pra_acc_doc_hdr`. The rest of this paragraph describes the earlier scope. **Earlier status: fixed (2026-12-16, commit `12ab5a1`, fix plan item 2.1, decision D3).** Only keys with a row inserted in this run are checked. Tested on a scratch table, on `pra_acc_doc_hdr` (5.8M rows) and on `bseg` (387M rows, Dev run `517893741006329`, two syncs): de-dup took 0.61 and 0.45 minutes and deleted 85 and 1,485,333 older copies; afterwards the whole table had 387,387,998 rows and as many distinct keys. Not run on `pra_acct_doc` (15.3B rows).

Observed on `bseg`: the second sync re-read 1,485,438 rows, and all but 105 were older copies that de-dup then deleted. `bseg` filters on the BKPF date columns `CPUDT` and `AEDAT` (`YYYYMMDD`), and the 1-minute `timestamp_adjustment_minutes` moves a date-only timestamp back to the previous day. Each sync therefore re-reads everything changed since yesterday. This is correct but costly; the adjustment could be skipped for date-only timestamps. Owner decision 2026-12-17 (fix plan item 5.14): no change; date-only timestamps keep the adjustment.

### 3.12 Medium: `LIMIT/OFFSET` paging without `ORDER BY`
When the source has no primary key, `order_by_clause` is empty (line 1250). HANA does not guarantee page order, so rows can be read twice or skipped. Without a key, de-duplication cannot repair this. Even with a key, rows deleted at the source during the read shift the pages and a row can be skipped.

**Status: not fixing for now (owner, 2026-12-16, decision D5 skipped).** **Partly fixed and tested (2026-12-17, commit `c788551`, fix plan item 2.4, owner request):** when the source has no primary key but the target has one (for example `acdoca`, whose key comes from `post_creation_sql`), the read is ordered by the target key. Tested with unit tests (U8) and Dev run `1070844765250649` (I13). Tables with no key in either place still read without `ORDER BY` (D5). Rows deleted at the source during a read can still shift the pages.

### 3.13 Medium: `audit_columns` is required but not validated
- `json.loads(df_tbl2sync.audit_columns)` in `load_data_from_source_system` (line 1350) fails for every table if `source_system.audit_columns` is NULL.
- `createDataFrame` fails on `[]`, or when a key is null in every entry.

**Status: fixed and tested (2026-12-17, commit `2c656f2`, fix plan item 3.4).** `audit_columns` is validated once before any table is synced; NULL, `[]`, invalid JSON or a missing key fails the run with a clear error. `df_audit` is built with an explicit schema. Dev run `409911652154752`: the three invalid values each failed the run before any table started.

### 3.14 Low
- The source row count (`select count(*)` on the full source table) runs on every sync, including incremental ones. This is cheap on HANA column tables, but it reads the whole table's row count each run.
- `dedup_target_table` logs `"... {table_name} ..."` without the `f` prefix, and calls `lg.info` without the `None` check used elsewhere. `get_target_table_timestamp` and `run_post_sync_sql` also call `lg` without the check.
- Housekeeping still runs before the load (the version 2 fix is not in version 3). **Fixed and tested (2026-12-16, commit `12ab5a1`, fix plan item 4.3, decision D7):** runs after a successful load, failures are warnings.
- The notebook's fallback defaults use category `%`, so a run without widgets syncs every category. **Fixed and tested (2026-12-17, commit `09724b1`, fix plan item 5.11, decision D8):** the fallback is removed; a missing or empty widget raises `RuntimeError: Missing job parameters (widgets): ...` before any table is synced (unit tests; Dev run `699716555157720`, task run `477937436756182`).
- **Inconsistent timestamp checks.** `timestamp_expression` and `timestamp_query` are tested with `is None` at lines 924 and 1387, but by truthiness at line 680. An empty string in config makes a table "append" with no timestamp filter, so the full table is appended on every run. **Fixed and tested (2026-12-17, commit `6dfdeea`, fix plan item 5.1, Dev run `433937571861115`):** one rule everywhere, NULL or blank means not set; a table with blank timestamp settings loads as wipeNload and writes no timestamps row.
- **Narrow timestamp format.** The adjustment in `get_target_table_timestamp` (line 947) accepts only `YYYYMMDD` or `YYYYMMDDHHMMSS`. A `TIMESTAMPL` value with a fraction, or a HANA `TIMESTAMP` string, makes the table fail on every run. **Fixed and tested (2026-12-17, commit `6dfdeea`, fix plan item 5.2, unit tests):** `TIMESTAMPL` (fraction kept) and `YYYY-MM-DD HH:MM:SS[.f]` are adjusted in their own format; any other format fails the table with an error that lists the supported formats. Date-only values keep moving back a whole day (item 5.14, owner decision).
- **Leftover token.** In `build_where_clause_for_sync`, if only timestamp1 has a value, the literal `{_tstmp_token2_}` stays in the WHERE clause and HANA returns a syntax error. **Fixed and tested (2026-12-17, commit `6dfdeea`, fix plan item 5.3, unit tests):** when a token the expression uses has no stored value, the timestamp filter is skipped with a warning and all rows are read, as on a first sync; de-dup removes the older copies. Tokens the expression does not use no longer matter.
- **NULL `batch_size`.** The read query becomes `limit None` and the table fails (line 1268). The DDL allows NULL. **Fixed and tested (2026-12-17, commit `6dfdeea`, fix plan item 5.4, Dev run `433937571861115`):** a NULL or non-positive value uses 1,000,000 and logs it.
- **Config DDL example uses the wrong key.** The `audit_columns` example in `tbl_source_system.sql` uses `"nullability"` for `zdtim_updated_utc`; the code reads `tgt_column_nullability`. If the real config row copied the example, that column is created nullable. The Dev row (`bi_test.db_jobctl.source_system`, read 2026-12-16) uses the correct key. **Fixed (2026-12-17, commit `09724b1`, fix plan item 5.12):** the example in `tbl_source_system.sql` now uses `tgt_column_nullability`. Read-only check 2026-12-17: all config rows use the correct key, in Dev (1 row) and in production (`prod_data_ingestion_framework.config.source_system`, 6 rows). The live column comment on `source_system.audit_columns` had the `"nullability"` typo in both workspaces. Dev was corrected on 2026-12-17 (owner request): `bi_test.db_jobctl.source_system.audit_columns` now has the same comment as `tbl_source_system.sql`. The version 2 Dev config table `dev_data_ingestion_framework.config.source_system` had the same typo in its `audit_columns` comment and was corrected the same way on 2026-12-17 (owner request). Production (`prod_data_ingestion_framework.config.source_system`) had the typo when first read on 2026-12-17 and was not to be updated. A later read-only check on 2026-12-17 (`information_schema.columns`, `PROD` profile) found it corrected: both entries use `tgt_column_nullability`, and the comment is identical to the one in `version3/tbl_source_system.sql`. The table shows `last_altered` 2026-12-17 18:39:28 UTC by `jshelat@hilcorp.com`. No commit or change-log entry records a production change. Who made it: closed by the owner on 2026-12-17, not to be followed up. The Dev comment fix was later reverted by a `RESTORE` and, per the owner (2026-12-17), is not to be re-applied.
- **Merge load types are ignored.** The `load_type` override honours only `wipeNload` (line 1252). The `merge-*` values listed in the DDL comment are ignored without a warning. **Fixed and tested (2026-12-17, commit `6dfdeea`, fix plan item 5.5, Dev run `433937571861115`):** other values are logged as a warning and ignored; the `load_type` comment in `tbl_saphana_source_table.sql` now lists only the supported behaviour (the live table comments are unchanged).
- **Wrong post-sync metrics.** `run_post_sync_sql` uses a history filter that excludes `UPDATE`, and the summary reports `numDeletedRows` as "Post-sync SQL Rows". Both are wrong for UPDATE or INSERT statements, or when the SQL targets another table. **Fixed and tested (2026-12-17, commit `6dfdeea`, fix plan item 5.6, Dev run `433937571861115`):** metrics come from the target table's first `WRITE`/`UPDATE`/`DELETE`/`MERGE` commit after the SQL, with the operation name and its own row count; SQL that does not change the target logs that instead of reporting an earlier commit.
- **Comment text "None".** `add_additional_columns` sets the comment to "None" when `tgt_column_comment` is missing (line 590), as in computed-column example 1. **Fixed and tested (2026-12-17, commit `6dfdeea`, fix plan item 5.7, Dev run `433937571861115`):** no `COMMENT` clause without a comment; quotes in comments are escaped.
- **Full history on every batch.** `get_operation_metrics_on_target_table` reads the whole table history after each batch (line 1135). `history(1)` would be enough.
- **Dead code.** These helpers are never called: `get_src_nonkey_columns_as_list`, `get_tgt_columns_as_list`, `get_tgt_nonkey_columns_as_list`, `get_tgt_additional_columns_as_list`, `get_all_columns_as_join`, `get_nonkey_columns_as_join`, `get_additional_columns_as_join`, `bld_upd_expr_for_audit_columns`, `download_logfile_from_s3`. Two of them also have parameter bugs: `get_tgt_nonkey_columns_as_list` passes the prefix to the wrong argument, and `get_tgt_additional_columns_as_list` takes its arguments in a different order from its siblings. **Fixed and tested (2026-12-17, commit `09724b1`, fix plan item 5.9):** these nine and five more that the de-dup rewrite (2.1) and the clustering sync (3.2) left unused (`get_tgt_pkey_columns_as_list`, `get_audit_columns_as_list`, `get_cluster_columns_as_list`, `get_pkey_columns_as_join`, `get_audit_columns_as_join`) are removed. `build_column_clause` and the helpers still in use now have unit tests (U5), and the same checks pass on real Spark (Dev run `399438097179115`).
- **Missing summary formatting.** `format_sync_log_metrics_df` does not format "Post-sync SQL Time (min)". **Fixed and tested (2026-12-17, commit `6dfdeea`, fix plan item 5.8):** the time and "Post-sync SQL Rows" are formatted; the summary also gains a "Post-sync SQL Operation" column.
- **SQL from widget values.** `source_system_init` builds its query from widget values with an f-string. It is internal, but parameters would be safer. **Fixed and tested (2026-12-17, commit `09724b1`, fix plan item 5.10):** `validate_run_parameters` checks all five values before they reach the secret scope, SQL or log file names, and `source_system_init` binds source type, source system, category and frequency as named parameters (`:name`). Catalog/schema and source type, which form table names, are limited to plain identifiers. Unit tests (U7) and Dev run `399438097179115` (LIKE patterns still match; an injected category is rejected before any table is synced).
- **Gaps in `saphana_source_table`.** Nothing prevents duplicate config rows. `exclude_deletions` is unused, and it and `post_sync_sql` have no column comments. **Fixed and tested (2026-12-17, commit `09724b1`, fix plan item 5.13):** two selected config rows for the same target table fail the run before any table is loaded (no table constraint, because Databricks does not enforce primary keys). `tbl_saphana_source_table.sql` has comments for `post_sync_sql` and `exclude_deletions`; the live Dev and production table comments are unchanged. Unit tests (U7) and Dev run `399438097179115`.

## 4. Open questions
1. Is version 3 intended to replace version 2 in production, and when? It lacks parallel loads, the two version 2 fixes, and the deletion work.
2. Access to `bi_test.db_jobctl` to document the config rows and metadata queries.
3. Should tables without a `liquid_cluster_expression` be clustered automatically (3.2)? Implemented as "no, leave them as they are" (version 2 behaviour); owner to confirm.
4. ~~How many config rows set `partition_expression`?~~ Answered 2026-12-16: none in Dev or production (3.7).
5. ~~Does the production `audit_columns` config row use `tgt_column_nullability` or `nullability` for `zdtim_updated_utc` (3.14)?~~ Answered 2026-12-17: all 6 production rows and the Dev row use `tgt_column_nullability`.

## 5. To-do list

Progress on these items is tracked in `version3_fix_plan.md`.

### 5.1 Code corrections
1. De-duplication keeps the oldest row (3.1).
2. `_AUTO_` liquid clustering never applies (3.2).
3. `post_creation_sql` runs against HANA (3.3).
4. Log parser hides all tables after a failed one (3.4).
5. Errors swallowed by `exec_query`, including `CREATE TABLE`, `TRUNCATE` and the setup steps (3.5).
6. Partitioned tables fail on load; partitioning conflicts with `CLUSTER BY AUTO` (3.7).
7. Report failed tables to the job; fix `exit(status)` and the `finally` block in `sync_sap_data_to_raw` (3.8, 2.4).
8. De-duplication can delete every copy of a key (3.9).
9. `OPTIMIZE ... FULL` on every sync (3.10).
10. De-duplication scans the whole table every run (3.11).
11. `LIMIT/OFFSET` paging without `ORDER BY` (3.12).
12. Validate `audit_columns` (3.13).
13. Low items (3.14).

### 5.2 Pre-deployment
1. Rename the `prod_raw.sap` columns that hold substituted special characters (for example `_SAPF15_STATUS`) to the SAP names (3.6).

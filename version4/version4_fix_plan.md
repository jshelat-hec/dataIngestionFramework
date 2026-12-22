# Data Ingestion Framework (DIF) - Version 4 Fix Plan

Status: DRAFT, created 2026-12-21. Requirements for the run log table and the Dev environment agreed with the owner on 2026-12-21. Items 4.1–4.5 done and tested (local and Dev, 2026-12-21).

Version 4 starts as a copy of `version3/` (code as of commit `34e5b82`, repository at `4ebbd3f`). Version 3 is not changed for this work (owner, 2026-12-21). Version 3's issues, fixes and tests are in `version3_project_summary.md` and `version3_fix_plan.md`.

## 1. Baseline

| File | Source |
|---|---|
| `version4/dataIngestionFramework.py` | Copy of `version3/dataIngestionFramework.py` |
| `version4/sap2databricks_raw_layer_main.py` | Copy of `version3/sap2databricks_raw_layer_main.py` |
| `version4/tbl_source_system.sql` | Copy of `version3/tbl_source_system.sql` |
| `version4/tbl_saphana_source_table.sql` | Copy of `version3/tbl_saphana_source_table.sql` |
| `version4/tbl_saphana_s4p_timestamps.sql` | Copy of `version3/tbl_saphana_s4p_timestamps.sql` |

## 2. Decisions

| ID | Question | Decision | Decided by / date |
|---|---|---|---|
| L1 | Keep the text log file, or log to a Unity Catalog table? | Log to a Delta table named in `source_system.dif_logs_table_name`. One summary record per table and per run; per-line logging to a table would cost a Delta commit per line. | Owner, 2026-12-21 |
| L2 | Config column for the log table | Rename `source_system.dif_logs_catalog_schema` to `dif_logs_table_name`, a three-part name `catalog.schema.table`, validated as three plain identifiers before use. | Owner, 2026-12-21 |
| L3 | Run-level record | Same table, `record_type` = `run` or `table`. The run record is written also when a run stops before any table (invalid parameters, missing secret, no matching tables, invalid `audit_columns`, duplicate config rows). | Owner, 2026-12-21 |
| L4 | When the table record is written | Once per processed config row (completed, failed, or skipped for invalid `computed_column` JSON), after housekeeping (OPTIMIZE/VACUUM) in `sync_sap_data_to_raw`, so their times are included. | Owner, 2026-12-21 |
| L5 | `records_updated`, `records_deleted`, `records_read` | Kept as they are: `records_read` equals `records_inserted`; `records_updated` and `records_deleted` stay 0 until the deletion work sets them. | Owner, 2026-12-21 |
| L6 | Time unit | Minutes, DOUBLE (as in the current summary). | Owner, 2026-12-21 |
| L7 | A failed log write | Logged as a warning; does not fail the table or the run. | Owner, 2026-12-21 |
| L8 | The text log file | Dropped, with the S3 upload and `parse_sync_log`. Each record holds its log lines (`log_messages`). The lines also go to the job/notebook output. `source_system.s3bucket_log_path` is dropped. A NULL `dif_logs_table_name` means no table logging, with a warning in the job output. | Owner, 2026-12-21 |
| L9 | Creating the log table | By hand from a new DDL file `version4/tbl_dif_sync_log.sql` (like the timestamps table); the framework does not create it. `CLUSTER BY AUTO`. | Owner, 2026-12-21 |
| L10 | Retention | At the end of each run, delete records older than one year, only for this run's parameters (`source_type`, `source_system`, `data_sync_category`, `data_sync_frequency` equal to the run's values). A failure is a warning. | Owner, 2026-12-21 |
| L11 | Caller in log lines | `log_message` passes `stacklevel=2`, so each line records the real function and line instead of `log_message`, line 65. | Owner, 2026-12-21 |

## 3. Work items

| ID | Change | Depends on | Code modified | Tested |
|---|---|---|---|---|
| 4.1 | Config: `dif_logs_table_name` replaces `dif_logs_catalog_schema`; `s3bucket_log_path` removed. Update `version4/tbl_source_system.sql` and `source_system_init`. Validate the name. | L2, L8 | Yes (2026-12-21). `source_system_init` selects `s.dif_logs_table_name` and no longer `s3bucket_log_path`. New `validate_log_table_name` (`LOG_TABLE_NAME_PATTERN`: three parts, letters, digits and `_`) and `get_dif_logs_table_name`, which reads the value on its own from `source_system` (bound parameters) so a run that finds no tables still has its log table; NULL, blank or invalid: warning, no table logging. `tbl_source_system.sql`: column renamed with a comment, `s3bucket_log_path` removed, `delta.columnMapping.mode = 'name'` added. The Dev table is not changed yet (item 4.5). | Local only (2026-12-21): U-v4 `test_4_1_*` |
| 4.2 | New DDL `version4/tbl_dif_sync_log.sql` with the columns in section 4. | L9 | Yes (2026-12-21). 70 columns, `CLUSTER BY AUTO`, deletion vectors, comments on the less obvious columns. Generated from `SYNC_LOG_COLUMNS` in the module; a unit test keeps the two equal. `sync_log_schema()` builds the Spark schema from the same list. | Local only (2026-12-21): U-v4 `test_4_2_*`; S-v4 (table created from the DDL on local Delta) |
| 4.3 | Code: in-memory collection of each table's log lines; table and run records; stream output; `stacklevel=2`; retention `DELETE`; remove the log file, S3 upload and `parse_sync_log`; printed run summary built from the records. | 4.1, 4.2 | Yes (2026-12-21). See "Implementation notes" below. | Local only (2026-12-21): U-v4 `test_4_3_*`, S-v4 |
| 4.4 | Tests: unit and local Spark tests for version 4; Dev tests that read the log table instead of log files. | 4.3 | Yes (2026-12-21): `tests/unit_v4`, `tests/spark_v4`, `tests/dev_v4` (section 6). | Yes (2026-12-21, U-v4, S-v4, I-v4) |
| 4.5 | Dev: change `bi_test.db_jobctl.source_system` (enable column mapping, rename `dif_logs_catalog_schema` to `dif_logs_table_name`, drop `s3bucket_log_path`, set the value), create the log table from `tbl_dif_sync_log.sql`, deploy to `dif_version4`, run the Dev tests. After this, version 3 no longer runs in Dev (L12). | 4.3, 4.4 | Yes (2026-12-21): `source_system` versions 7–11, `bi_test.db_jobctl.dif_sync_log` created (change log). | Yes (2026-12-21, Dev run `670282231561108`, 35 of 35 checks) |

| 4.6 | Per-table de-dup scope (L15): `dedup_scope` in `saphana_source_table` (`table` / `incremental`); for `incremental`, the cutoff is the `table_start_utc` of the table's latest completed record in the run log table, minus a margin; the de-dup then checks only keys with a row inserted at or after the cutoff. A failed de-dup leaves no completed record, so the next run's cutoff still covers it. Log columns `dedup_scope` and `dedup_since_utc`. | L15, 4.3 | Yes (2026-12-22). `get_dedup_scope` (NULL/blank → `table`, case-insensitive, other values a warning and `table`); `get_last_dedup_start` (`max(table_start_utc)` of completed table records for the target, bound parameter); `set_dedup_scope`, called in `sync_sap_data_to_raw` before the load, sets `sync_rec["dedup_scope"]` and `["dedup_since_utc"]` (latest completed start minus `DEDUP_INCREMENTAL_MARGIN_MINUTES` = 60, for clock differences between the driver and Spark); no record, no log table or a failed read → whole table. `build_dedup_queries(..., since_utc_micros)` adds `WHERE EXISTS (SELECT 1 FROM <table> AS new WHERE unix_micros(new.<ts>) >= <cutoff> AND <key join>)` to the ranked rows used by the view and the count, so all rows of the selected keys are ranked (no `GROUP BY`/`DISTINCT`, D9). Two log columns added at the end of `SYNC_LOG_COLUMNS` and `tbl_dif_sync_log.sql` (72); `dedup_scope` added to `tbl_saphana_source_table.sql`. | Local only (2026-12-22): U-v4 `test_v4_dedup_scope.py` (21 tests), S-v4 `test_v4_dedup_scope_delta.py` (3 tests) |

**Implementation notes (4.3).**
- `setup_logging(logtype, logger_name)` adds a stdout stream handler and a `LogMessageBuffer` (in-memory) to a logger named per run (`dif.<run_id>`); `close_logging` removes them. No file, no `/dbfs`, no S3 upload, no `boto3`, no `os`.
- `log_message` passes `stacklevel=2` (`add_sync_warning` passes 3), so the function and line in each line are the real caller.
- `sync_sap_data_to_raw`: sets up logging first; validates the run parameters; reads the job ids and `current_user()` (`get_run_context`) and the log table; then the secret and config as before. Each table's lines are taken from the buffer when the table starts and ends; its record is built after housekeeping (`build_table_record`) and written at once (`write_log_records`, one append commit). The run record (`build_run_record`) is written in the `finally` block, then `delete_old_log_records` and `print_run_summary`.
- **Exception to L3:** when the run parameters themselves are invalid, the config cannot be read, so no log table is known and the run is reported only in the job output.
- New values in `sync_rec`, set where they happen: `failed_step` (`sync_table_data` step name, otherwise the step in `load_data_from_source_system`, or `validate computed_column`), `table_created`, `batch_size`, `batches`, `dedup_time_in_minutes`, `optimize_full`, `optimize_time_in_minutes`, `vacuum_time_in_minutes`, `post_sync_sql_time_in_minutes`, `post_sync_sql_operation`, `post_sync_sql_rows`, `sync_status`, `table_start_utc`, `table_end_utc`, `table_time_in_minutes`, `clustering_after` (`AUTO`, the key list, or `NONE` after housekeeping, completed tables only).
- `sync_start_time` and `sync_end_time` are now taken in UTC (`datetime.now(timezone.utc)`); version 3 used the driver's local time. All timestamps are written as timezone-aware UTC values, so the stored instant does not depend on the session time zone.
- Added to `warnings` (they did not fail the table, D2): a failed OPTIMIZE/VACUUM, a failed `post_sync_sql`. The run record's `warnings` lists table records that could not be written.
- The "Sync Summary:" line is still logged for each table (now one line of JSON) and is part of `log_messages`.
- Removed: `extract_sync_log_segments`, `extract_json_after`, `parse_sync_log_segment`, `format_sync_log_metrics_df`, `parse_sync_log`, `upload_logfile_to_s3`, the file-based `setup_logging`.

## 4. Columns of the log table

The 24 `sync_rec` keys keep their names. "Record" says which record type fills a column; the other type leaves it NULL.

| Column | Type | Record | Content |
|---|---|---|---|
| `record_type` | STRING NOT NULL | both | `run` or `table` |
| `run_id` | STRING NOT NULL | both | Unique per call of `sync_sap_data_to_raw`; groups a run's records |
| `logged_at_utc` | TIMESTAMP NOT NULL | both | When the record was written; used by the retention `DELETE` |
| `source_type`, `source_system` | STRING | both | Run parameters |
| `data_sync_category`, `data_sync_frequency` | STRING | both | Run parameters as passed (may be a LIKE pattern such as `%`); used by the retention `DELETE` |
| `dif_config_catalog_schema` | STRING | both | Run parameter `catalog_name` |
| `job_id`, `job_run_id`, `task_run_id` | BIGINT | both | From the notebook context; NULL for interactive runs |
| `run_by` | STRING | both | `current_user()` |
| `error` | STRING | both | Table: failing step and error. Run: why the run failed or stopped |
| `warnings` | ARRAY<STRING> | both | Problems that did not fail the table |
| `log_messages` | ARRAY<STRUCT<logged_at_utc: TIMESTAMP, level: STRING, function: STRING, line: INT, message: STRING>> | both | The table's log lines; for the run record, the run-level lines |
| `run_status` | STRING | run | `completed` or `failed` |
| `run_start_utc`, `run_end_utc` | TIMESTAMP | run | |
| `run_time_in_minutes` | DOUBLE | run | |
| `tables_total`, `tables_failed` | INT | run | |
| `failed_tables` | ARRAY<STRING> | run | Target table names |
| `sync_order` | INT | table | From the config row |
| `table_data_sync_category`, `table_data_sync_frequency` | STRING | table | The config row's own values (differ from the run parameters when the run used a pattern) |
| `source_schema`, `source_table` | STRING | table | |
| `target_catalog`, `target_schema`, `target_table` | STRING | table | |
| `source_object_name`, `target_object_name` | STRING | table | `sync_rec` |
| `sync_status` | STRING | table | `completed` or `failed` |
| `failed_step` | STRING | table | Step name alone, e.g. `truncate target table` |
| `table_created` | BOOLEAN | table | The table was created in this sync |
| `table_start_utc`, `table_end_utc` | TIMESTAMP | table | Whole table, from start to after housekeeping |
| `table_time_in_minutes` | DOUBLE | table | |
| `load_type`, `filter_expression` | STRING | table | `sync_rec` |
| `target_timestamp1`, `target_timestamp2`, `adjusted_target_timestamp1`, `adjusted_target_timestamp2`, `source_timestamp1`, `source_timestamp2` | STRING | table | `sync_rec`; text because the formats differ by table |
| `records_read`, `records_inserted`, `records_updated`, `records_deleted` | BIGINT | table | `sync_rec` (L5) |
| `src_table_record_count`, `tgt_table_record_count` | BIGINT | table | `sync_rec` |
| `sync_start_time`, `sync_end_time` | TIMESTAMP | table | `sync_rec`: start and end of the read and write phase only, stored as UTC |
| `sync_time_in_minutes` | DOUBLE | table | `sync_rec` |
| `batch_size`, `batches` | BIGINT, INT | table | Batch size used and number of `LIMIT/OFFSET` pages |
| `timestamp_adjustment_minutes` | INT | table | From the config row |
| `dedup_rows_deleted`, `dedup_tied_keys` | BIGINT | table | `sync_rec` |
| `dedup_time_in_minutes` | DOUBLE | table | Today only in a log line |
| `liquid_cluster_expression` | STRING | table | From the config row |
| `cluster_keys_changed` | BOOLEAN | table | `sync_rec` |
| `clustering_after` | STRING | table | `AUTO` or the key list, from `DESCRIBE DETAIL` |
| `optimize_full` | BOOLEAN | table | Today only in a log line |
| `optimize_time_in_minutes`, `vacuum_time_in_minutes` | DOUBLE | table | Today only in log lines |
| `post_sync_sql_time_in_minutes` | DOUBLE | table | Today only in a log line |
| `post_sync_sql_operation`, `post_sync_sql_rows` | STRING, BIGINT | table | Today only in the "Post-sync SQL Metrics" log line |

## 5. Environment decisions

| ID | Question | Decision | Decided by / date |
|---|---|---|---|
| L12 | Where version 4 runs in Dev | Option B: the same schema as version 3, `bi_test.db_jobctl` (config, timestamps and target tables). Version 3 is no longer run in Dev once `source_system` is changed for version 4 (it selects `dif_logs_catalog_schema` and reads `s3bucket_log_path`). | Owner, 2026-12-21 |
| L13 | Deployment and test layout | Dev folder `/Workspace/Users/jshelat@hilcorp.com/dif_version4`, deploy script and test notebooks under `tests/dev_v4/`, unit tests under `tests/unit_v4/`. The version 3 tests stay as they are. | Owner, 2026-12-21 |
| L14 | Change log for version 4 work | This file (`version4/version4_fix_plan.md`, section 7). The session-continuity and scratch-files steering files name it. | Owner, 2026-12-21 |
| L15 | De-dup scope per table (Dev run `545565439813524`: whole-table de-dup on `pra_acct_doc`, 15.4B rows, took 111 min) | New config column `saphana_source_table.dedup_scope`: `table` (whole table every run, the default for NULL) or `incremental` (only keys with a row inserted since the last successful de-dup of the table, taken from the run log table; whole table when no such record exists). Version 4 only; version 3 unchanged. No extra scheduled whole-table check. | Owner, 2026-12-22 |

## 6. Tests

| ID | Where | What | Passing |
|---|---|---|---|
| U-v4 | `tests/unit_v4/` | The version 3 unit suite copied and pointed at `version4/` (`conftest.py`). Adapted for version 4 by a one-off script: tests of the removed parser, S3 upload and file logging dropped; tests that read the run's log text use `_v4_helpers.logging_with_file`, which adds a file handler in the test only. New `test_v4_run_log.py` (63 tests): table-name validation and lookup, `source_system_init` query, DDL equal to `SYNC_LOG_COLUMNS`, every version 3 Sync Summary key and every `sync_rec` key is a column, Spark schema, value conversion, stdout and buffer logging with the real caller, records, one-commit write, failed write, scoped retention `DELETE`, `sync_table_data` batches and UTC times, housekeeping times, post-sync values, and `sync_sap_data_to_raw` end to end (one table record per table after housekeeping, then the run record and the retention `DELETE`; each table record holds only its own lines; run record when the run stops early; invalid parameters; no log table). | Yes (2026-12-21): 381 passed (`uv run --no-project --with pytest --with pandas pytest tests/unit_v4 -q`). Mutation check: four deliberate bugs (no `stacklevel`, retention without the category filter, a record written before housekeeping, no run record on an early stop) each failed at least one test. Version 3 suite unchanged: 335 passed. |
| S-v4 | `tests/spark_v4/` | The version 3 local Spark tests, plus `test_v4_run_log_delta.py`: the table created from `tbl_dif_sync_log.sql` (without `CLUSTER BY AUTO` and the three-part name, which need Unity Catalog) accepts table and run records written by `write_log_records`, with nested `log_messages`, arrays and UTC instants; the retention `DELETE` removes only records older than a year with the same parameters (a `MIS%` record and an `ACCT` record are kept). | Yes (2026-12-21): 40 passed in 138 s (PySpark 4.0.1, delta-spark 4.0, JDK 21). |
| I-v4 | `tests/dev_v4/test_v4_run_log.py` | On Dev with the changed `source_system` and `bi_test.db_jobctl.dif_sync_log`: log table configured and `CLUSTER BY AUTO`; a MISC sync writes one run record and one record per table with the same `run_id`; table records completed with rows equal to the table counts, config values, ordered UTC times, housekeeping times, plain OPTIMIZE, batches, clustering, their own log lines with the real caller, no warnings; run record with counts, job/task run ids from the notebook context, `run_by`, run-level lines only; the output has the log lines and the run summary; the retention `DELETE` removes only the old record with the same parameters; a run with no matching tables returns False and writes one failed run record; test records removed. | Yes (2026-12-21, Dev run `670282231561108`, task run `797312393702262`, code `4d92c95`, 35 of 35 checks) |

## 7. Change log

| Date | Item | Change | By |
|---|---|---|---|
| 2026-12-21 | — | Owner request: version 4 for the run log table; version 3 left alone. Created `version4/` as a byte-for-byte copy of the five files in `version3/` (checked by hash) and this plan with the requirements agreed on 2026-12-21. Partial edits to `docs/version3_fix_plan.md` from the interrupted previous turn (decision D10, batch 7, status line) were reverted; the diff is saved in `.scratch/v3_plan_aborted_edits.diff` (not tracked). | Kiro |
| 2026-12-21 | — | Owner answers recorded as L12 (Dev: same schema `bi_test.db_jobctl`, version 3 no longer run in Dev once `source_system` changes), L13 (Dev folder `dif_version4`, `tests/dev_v4/`, `tests/unit_v4/`) and L14 (this file is the version 4 change log). Moved this plan from `docs/version4_plan.md` to `version4/version4_fix_plan.md` (owner). Updated `.kiro/steering/session-continuity.md` and `.kiro/steering/scratch-files.md` to name both change logs and the `dif_version4` folder. No code or Databricks change. | Kiro |
| 2026-12-21 | 4.1–4.4 | Code for items 4.1–4.3 in `version4/dataIngestionFramework.py`, `version4/tbl_source_system.sql`, new `version4/tbl_dif_sync_log.sql` (generated from `SYNC_LOG_COLUMNS` by a one-off script in `.scratch/`) and the notebook message in `version4/sap2databricks_raw_layer_main.py`. Tests: `tests/unit_v4/` (381 passed; mutation check of four deliberate bugs, each caught), `tests/spark_v4/` (40 passed, including the local Delta write and retention test). `version3/` and the version 3 tests are unchanged (unit suite 335 passed). Items 4.1–4.3 code done and tested locally; 4.4 partly (Dev tests still to write); new item 4.5 for the Dev changes. Nothing changed in Databricks. | Kiro |
| 2026-12-21 | 4.5 step 1 | Owner approved steps 1–5 of item 4.5. Read-only backup of Dev `bi_test.db_jobctl.source_system` before any change: 1 row (`saphana`/`s4p`), table at Delta version 6 (2026-12-17 19:13:59 UTC, `CHANGE COLUMN`); no column mapping; `s3bucket_log_path = 'hilcorp-bi-databricks-logging-dev'` (lost when the column is dropped), `dif_logs_catalog_schema = 'bi_test.db_jobctl'`, `dif_timestamps_catalog_schema = 'bi_test.db_jobctl'`. Full row saved in `.scratch/v4_source_system_before.json` (not tracked); version 6 stays readable with time travel. `bi_test.db_jobctl.dif_sync_log` did not exist. | Kiro |
| 2026-12-21 | 4.5 steps 2–4 | Dev, `DEV` profile, SQL warehouse `698745db7da46ba3` (script `.scratch/v4_dev.py`, not tracked). `bi_test.db_jobctl.source_system`: version 7 `SET TBLPROPERTIES` (`delta.columnMapping.mode = 'name'`, cannot be undone), version 8 `RENAME COLUMN dif_logs_catalog_schema TO dif_logs_table_name`, version 9 `DROP COLUMNS s3bucket_log_path`, version 10 column comment on `dif_logs_table_name` (same text as `version4/tbl_source_system.sql`), version 11 `UPDATE` setting `dif_logs_table_name = 'bi_test.db_jobctl.dif_sync_log'` for `saphana`/`s4p` (bound parameter). Created `bi_test.db_jobctl.dif_sync_log` from `version4/tbl_dif_sync_log.sql`: 70 columns, 0 rows. Read back: `source_system` has 14 columns ending with `dif_timestamps_catalog_schema`, `dif_logs_table_name`, no `s3bucket_log_path`; the row holds the new value. From now on version 3 cannot run in Dev (L12). | Kiro |
| 2026-12-21 | 4.5 step 5 | New Dev harness `tests/dev_v4/` (`deploy_v4.ps1`, notebook `test_v4_run_log.py`, spec `v4_run_log_runs.json`, README), commit `8db4d57`. First deployment of version 4 to `/Workspace/Users/jshelat@hilcorp.com/dif_version4` (exported module, entry-point notebook and test notebook identical to `8db4d57`). Dev run `980387413563505` submitted: MISC sync (loads `tj30`, `tj30t`), a run with category `ZZ_V4_NOSUCH`, and the retention check with two synthetic old records; the notebook deletes its test records at the end. | Kiro |
| 2026-12-21 | 4.5 step 5 | Dev run `980387413563505` (task run `575377895516982`, code `8db4d57`) failed 1 of 35 checks, a test bug: `B_tj30t_own_log_lines` looked for another table's "Sync started" line with a substring match, and `tj30` is a prefix of `tj30t`. The stored lines are correct (read-only check of `log_messages`: each table record holds its own 9 lines, from "Sync started" to "Sync completed", with functions `sync_sap_data_to_raw`, `sync_table_data`, `dedup_target_table`, `load_data_from_source_system`, `run_step`; the run record holds the 3 run-level lines). All other checks passed: one run record and one record per table with the same `run_id`; `tj30` 566 and `tj30t` 1,063 rows, equal to the table counts; job, job run and task run ids equal to the notebook context (`34149095844211`, `980387413563505`, `575377895516982`); `run_by` set; clustering `MANDT, STSMA, ESTAT` and `AUTO`; plain OPTIMIZE; the retention `DELETE` removed the old MISC record and kept the `ZZ_V4_TEST` one; the `ZZ_V4_NOSUCH` run wrote one failed run record (`No tables found for synchronization.`); test records removed. Loaded `tj30` and `tj30t` (Dev). The log table now holds that run's 3 records. Check fixed to an exact comparison; re-run follows. | Kiro |
| 2026-12-21 | 4.5 step 5 | Deployed `4d92c95` to `dif_version4` (exported module and `test_v4_run_log` identical; module unchanged since `0635bbb`). Re-run submitted: Dev run `670282231561108` (same spec; loads `tj30`, `tj30t`). | Kiro |
| 2026-12-21 | 4.5 step 5 | Dev run `670282231561108` (task run `797312393702262`, code `4d92c95`) passed 35 of 35 checks. MISC sync: `tj30` 566 and `tj30t` 1,063 rows (wipeNload, equal to the table counts), 1 batch each, table times 1.32 and 1.18 min, OPTIMIZE 0.07 and 0.01 min, VACUUM 0.99 min each, clustering `MANDT, STSMA, ESTAT` and `AUTO`, 9 log lines each with the real caller; run record `658a2815-d9db-458a-97e6-4fa4aae4d75a` (job `575328634444906`, job run `670282231561108`, task run `797312393702262`, `jshelat@hilcorp.com`), 2 tables, 0 failed, 2.59 min. Retention left only `zz_v4_old_other`. The `ZZ_V4_NOSUCH` run wrote one failed run record. Test records removed. Loaded `tj30` and `tj30t` (Dev). `bi_test.db_jobctl.dif_sync_log` keeps the records of the two MISC runs (`980387413563505`, `670282231561108`). Items 4.4 and 4.5 marked done and tested. | Kiro |
| 2026-12-21 | — | Owner request: run version 4 for all tables in the Dev configuration. New spec `tests/dev_v4/v4_all_tables_run.json` (entry-point notebook `dif_version4/sap_databricks_sync_sdk/src/sap2databricks_raw_layer_main`, category `%`, frequency `%`, 12-hour timeout). Deployed code is `4d92c95` (module unchanged since `0635bbb`; later commits are docs only). Dev run `507028420276209` submitted: syncs all 8 active rows (`acdoca`, `bkpf`, `bseg`, `fagl_011zc`, `pra_acc_doc_hdr`, `pra_acct_doc`, `tj30`, `tj30t`), loads data into them, and writes the run log records to `bi_test.db_jobctl.dif_sync_log`. | Kiro |
| 2026-12-21 | — | Dev run `507028420276209` (task run `606485415293163`) failed at once with `ModuleNotFoundError: No module named 'sap_databricks_sync_sdk'`: the spec ran the entry-point notebook directly, and only a test notebook puts the deployment folder on `sys.path` (version 3 used `tests/dev/run_v3_sync.py` for that). Nothing was synced or logged. Added `tests/dev_v4/run_v4_sync.py` (same as `run_v3_sync.py`, for `dif_version4`), pointed `v4_all_tables_run.json` at it, added it to `deploy_v4.ps1` and the README (commit `7fa26a1`). Deployed `7fa26a1` (exported runner and module identical; module unchanged since `0635bbb`). Re-submitted: Dev run `545565439813524` (all active Dev rows, category `%`, frequency `%`; loads data into all 8 tables). | Kiro |
| 2026-12-22 | — | Dev run `545565439813524` (task run `519010812597836`, code `7fa26a1`, all active Dev rows) finished SUCCESS, 2026-12-21 20:11:16 – 2026-12-22 01:25:23 UTC. Read-only check of `bi_test.db_jobctl.dif_sync_log` (`job_run_id = 545565439813524`): 8 table records, all completed with no error or warning, and one run record (completed, 8 tables, 0 failed, 313.92 min). Per table (inserted / older copies deleted / rows after / table min): `bseg` 10,507,170 / 8,273,245 / 397,844,192 / 32.79; `acdoca` 1,188,957 / 789 / 1,966,020 / 4.15; `bkpf` 140,798 / 43,001 / 22,856,789 / 1.38 (post-sync SQL 0.25 min); `fagl_011zc` 33,025 / 0 / 33,025 / 0.59; `pra_acc_doc_hdr` 8,710 / 7 / 5,866,138 / 0.78; `pra_acct_doc` 79,234,238 / 703,924 / 15,426,678,814 / 272.51 (80 batches, load 158.45 min, first whole-table de-dup on this table 111.1 min); `tj30` 566 / 0 / 566 / 0.69; `tj30t` 1,063 / 0 / 1,063 / 0.57. No OPTIMIZE FULL; clustering as configured. Loaded data into all 8 Dev tables. | Kiro |
| 2026-12-22 | 4.6 | Owner decision L15 (`dedup_scope` = `table` / `incremental`, version 4 only). Code in `version4/dataIngestionFramework.py`, `version4/tbl_saphana_source_table.sql`, `version4/tbl_dif_sync_log.sql` (72 columns). Tests: new `tests/unit_v4/test_v4_dedup_scope.py` (21), `tests/spark_v4/test_v4_dedup_scope_delta.py` (3, local Delta: incremental keeps a key with only old copies, removes older copies of keys inserted after the cutoff including copies before it; a later failed record does not move the cutoff); two column-count assertions in `test_v4_run_log.py` updated. `tests/unit_v4` 402 passed, `tests/spark_v4` 43 passed, version 3 unit suite 335 passed (version 3 unchanged). Mutation check: without the cutoff filter a unit test fails. Nothing changed in Databricks yet. | Kiro |

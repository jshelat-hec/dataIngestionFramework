# Data Ingestion Framework (DIF) - Version 4 Fix Plan

Status: DRAFT, created 2026-12-21. Requirements for the run log table and the Dev environment agreed with the owner on 2026-12-21. Work items not started.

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
| 4.1 | Config: `dif_logs_table_name` replaces `dif_logs_catalog_schema`; `s3bucket_log_path` removed. Update `version4/tbl_source_system.sql` and `source_system_init`. Validate the name. | L2, L8 | No | No |
| 4.2 | New DDL `version4/tbl_dif_sync_log.sql` with the columns in section 4. | L9 | No | No |
| 4.3 | Code: in-memory collection of each table's log lines; table and run records; stream output; `stacklevel=2`; retention `DELETE`; remove the log file, S3 upload and `parse_sync_log`; printed run summary built from the records. | 4.1, 4.2 | No | No |
| 4.4 | Tests: unit and local Spark tests for version 4; Dev tests that read the log table instead of log files. | 4.3 | No | No |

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
| L14 | Change log for version 4 work | This file (`version4/version4_fix_plan.md`, section 6). The session-continuity and scratch-files steering files name it. | Owner, 2026-12-21 |

## 6. Change log

| Date | Item | Change | By |
|---|---|---|---|
| 2026-12-21 | — | Owner request: version 4 for the run log table; version 3 left alone. Created `version4/` as a byte-for-byte copy of the five files in `version3/` (checked by hash) and this plan with the requirements agreed on 2026-12-21. Partial edits to `docs/version3_fix_plan.md` from the interrupted previous turn (decision D10, batch 7, status line) were reverted; the diff is saved in `.scratch/v3_plan_aborted_edits.diff` (not tracked). | Kiro |
| 2026-12-21 | — | Owner answers recorded as L12 (Dev: same schema `bi_test.db_jobctl`, version 3 no longer run in Dev once `source_system` changes), L13 (Dev folder `dif_version4`, `tests/dev_v4/`, `tests/unit_v4/`) and L14 (this file is the version 4 change log). Moved this plan from `docs/version4_plan.md` to `version4/version4_fix_plan.md` (owner). Updated `.kiro/steering/session-continuity.md` and `.kiro/steering/scratch-files.md` to name both change logs and the `dif_version4` folder. No code or Databricks change. | Kiro |

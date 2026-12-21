# DIF Version 3 - Function Map

Flowcharts of how the functions in `version3/` call each other, in run order. Built on 2026-12-17 from the code at commit `8ae0b64`. The call graph was read from the code with Python's `ast` module, so every arrow is a real call. Line numbers refer to `version3/dataIngestionFramework.py` at that commit and will move as the code changes.

Legend used in the charts:

- Blue nodes run SQL on SAP HANA over JDBC.
- Red nodes end the run or fail the table.
- Amber nodes log a warning or error and continue (log-and-continue, decision D2).
- Other nodes run in Databricks (`spark.sql`, Delta API or Python).

## 1. Run level: notebook and `sync_sap_data_to_raw`

One job task syncs every config row for one source system, category and frequency. A failed table does not stop the others (D1). The run fails at the end if any table failed.

```mermaid
flowchart TD
    NB["sap2databricks_raw_layer_main.py<br/>read 5 widgets"] --> W{"any widget<br/>missing or blank?"}
    W -- yes --> WF["RuntimeError: Missing job parameters"]
    W -- no --> S["sync_sap_data_to_raw (2353)"]

    S --> P{"validate_run_parameters (171)<br/>values valid?"}
    P -- no --> RF["return False"]
    P -- yes --> SEC["get_source_system_option (367)<br/>JDBC options from secret scope"]
    SEC --> CFG["source_system_init (196)<br/>config rows, bound parameters"]
    CFG --> C0{"any rows?"}
    C0 -- no --> RF
    C0 -- yes --> LOG["setup_logging (1794)<br/>/dbfs/tmp log file"]
    LOG --> AUD{"validate_audit_columns (1876)<br/>valid?"}
    AUD -- no --> RF
    AUD -- yes --> DUP{"find_duplicate_target_tables (1903)<br/>duplicates?"}
    DUP -- yes --> RF
    DUP -- no --> LOOP["for each config row<br/>(sync_order, target_table)"]

    LOOP --> INIT["init_sync_rec (11)<br/>log: Sync started"]
    INIT --> CJ{"validate_source_system_table_data (1844)<br/>computed_column JSON valid?"}
    CJ -- no --> TF["table failed<br/>Sync Summary with error"]
    CJ -- yes --> LD["load_data_from_source_system (1680)<br/>see section 2"]
    LD -- False --> TF
    LD -- True --> HK["vacuum_and_optimize (1922)<br/>see section 6"]
    HK --> DONE["log: Sync completed"]
    TF --> NEXT{"more rows?"}
    DONE --> NEXT
    NEXT -- yes --> LOOP
    NEXT -- no --> END1{"any table failed?"}
    END1 -- yes --> RF
    END1 -- no --> RT["return True"]

    RF --> FIN["finally (when logging was set up):<br/>close log, upload_logfile_to_s3 (2337),<br/>parse_sync_log (2313), print summary"]
    RT --> FIN
    FIN --> NBR{"notebook: status True?"}
    NBR -- no --> NBF["RuntimeError: Data sync failed"]
    NBR -- yes --> NBOK["Data sync completed"]

    classDef fail fill:#f8d7da,stroke:#b02a37,color:#000
    classDef hana fill:#cfe2ff,stroke:#0a58ca,color:#000
    class WF,RF,TF,NBF fail
```

## 2. Per table: `load_data_from_source_system` (1680)

The steps run in this order. A step that returns False or raises fails the table; the `finally` block always logs the Sync Summary (with `sync_rec["error"]` naming the step) and frees the cached DataFrames.

```mermaid
flowchart TD
    A["load_source_table_columns (399)<br/>source_table_metadata_query"] --> A1{"columns found?"}
    A1 -- no --> F["table failed"]
    A1 -- yes --> B["check_and_create_target_table (790)<br/>see section 3"]
    B --> B1{"returned Yes?"}
    B1 -- no --> F
    B1 -- yes --> C["load_target_table_columns (904)<br/>information_schema query"]
    C --> C2["join audit_columns<br/>(dml_action per audit column)"]
    C2 --> D["build_column_map (961)<br/>source x target, computed columns"]
    D --> E["get_target_table_timestamp (1053)<br/>read_timestamp_value (274), adjust_timestamp_value (1097)"]
    E --> G{"timestamp_query set?"}
    G -- yes --> G1["get_source_table_timestamp (1291)<br/>new max timestamps"]
    G -- no --> H
    G1 --> H["sync_table_data (1570)<br/>see section 4"]
    H --> I{"incremental?<br/>is_incremental (80)"}
    I -- yes --> I1["write_timestamp_value (308)<br/>MERGE into timestamps table"]
    I -- no --> J
    I1 --> J["sync_liquid_cluster (1180)<br/>see section 5"]
    J --> K["dedup_target_table (2049)<br/>see section 5"]
    K --> K1{"de-dup ok?"}
    K1 -- no --> F
    K1 -- yes --> L{"post_sync_sql set?"}
    L -- yes --> L1["run_post_sync_sql (1490)<br/>see section 5"]
    L -- no --> M
    L1 --> M["count target rows<br/>tgt_table_record_count"]
    M --> OK["return True"]

    C -. None .-> F
    D -. None .-> F
    E -. False .-> F
    G1 -. False .-> F
    H -. False .-> F
    I1 -. False .-> F

    classDef fail fill:#f8d7da,stroke:#b02a37,color:#000
    classDef hana fill:#cfe2ff,stroke:#0a58ca,color:#000
    classDef warn fill:#fff3cd,stroke:#997404,color:#000
    class F fail
    class A,G1 hana
    class J,L1 warn
```

`sync_liquid_cluster` and `run_post_sync_sql` are log-and-continue: their result does not fail the table.

## 3. Table creation: `check_and_create_target_table` (790)

Runs every sync. The creation steps run only when the table does not exist yet.

```mermaid
flowchart TD
    X["target_object_exists (499)<br/>target_table_exists_query"] --> X1{"result"}
    X1 -- "-1 error" --> NO["return No<br/>(table fails)"]
    X1 -- "1 exists" --> PK
    X1 -- "0 missing" --> CT["create_target_table (567)<br/>CREATE TABLE (raises on error),<br/>escape_sql_string (116) for comments"]
    CT --> CT1{"created?"}
    CT1 -- no --> NO
    CT1 -- yes --> TP["set_target_table_properties (530)<br/>defaults, column mapping, deletion vectors"]
    TP --> TC["add_target_table_comments (606)<br/>DD02T table comment"]
    TC --> TG["add_target_table_column_tags (640)<br/>DD03VT rollname, domname, checktable"]
    TG --> PC{"post_creation_sql set?"}
    PC -- yes --> PC1["exec_query (128) with spark.sql"]
    PC1 -- fails --> DROP["DROP the new, empty table<br/>return No (5.19)"]
    PC -- no --> AC
    PC1 --> AC["add_additional_columns (679)<br/>computed columns"]
    AC --> AA["add_additional_columns (679)<br/>audit columns"]
    AC -- fails --> DROP
    AA -- fails --> DROP
    AA --> TS{"incremental?"}
    TS -- yes --> TS1["write_timestamp_value (308)<br/>empty timestamps row"]
    TS -- no --> PK
    TS1 --> PK["target_object_exists (499)<br/>target_table_pkey_exists_query"]
    PK --> PK1{"primary key exists?"}
    PK1 -- no --> PK2["create_target_table_pkey (751)<br/>source key via build_column_clause (430)"]
    PK1 -- yes --> YES["return Yes"]
    PK2 --> YES

    classDef fail fill:#f8d7da,stroke:#b02a37,color:#000
    classDef hana fill:#cfe2ff,stroke:#0a58ca,color:#000
    classDef warn fill:#fff3cd,stroke:#997404,color:#000
    class NO,DROP fail
    class TC,TG hana
    class TP,TS1,PK2 warn
```

Comments, tags, properties, the empty timestamps row and the primary key step are log-and-continue. When `post_creation_sql`, the computed columns or the audit columns fail, the new table is dropped (it holds no rows) and the table fails, so the next run creates it again from scratch (item 5.19). An existing table is never dropped. Table comment and tag values are read from HANA, then written with `spark.sql`.

## 4. Data load: `sync_table_data` (1570)

```mermaid
flowchart TD
    S1["get_src_columns_as_list (2480)<br/>get_src_additional_columns_as_list (2512)<br/>select list"] --> S2["build_where_clause_for_sync (1237)<br/>filter_expression + timestamp tokens"]
    S2 --> S3["build_read_order_by (1534)<br/>source key, else target key (2.4)"]
    S3 --> S4["load_type override: wipeNload or warning<br/>get_batch_size (95)"]
    S4 --> S5["select count(*) on source<br/>src_table_record_count"]
    S5 --> S6{"wipeNload?"}
    S6 -- yes --> S7["TRUNCATE target<br/>(raises: table fails before any write)"]
    S6 -- no --> R
    S7 --> R["read page:<br/>select ... where ... order by ... limit batch offset n"]
    R --> WR["append to Delta table<br/>saveAsTable, mergeSchema"]
    WR --> MT["get_operation_metrics_on_target_table (1338)<br/>latest WRITE in history(20): numOutputRows"]
    MT --> MORE{"rows written = batch size?"}
    MORE -- yes --> R
    MORE -- no --> FIN["sync_end_time, sync_time_in_minutes<br/>return True"]

    S5 -. error .-> F["table failed<br/>sync_rec error names the step"]
    S7 -. error .-> F
    R -. error .-> F
    WR -. error .-> F
    MT -. no WRITE .-> F

    classDef fail fill:#f8d7da,stroke:#b02a37,color:#000
    classDef hana fill:#cfe2ff,stroke:#0a58ca,color:#000
    class F fail
    class S5,R hana
```

## 5. After the load: clustering, de-dup, post-sync SQL

### `sync_liquid_cluster` (1209)

Every path that leaves the clustering unchanged because of a problem logs a warning and adds it to `sync_rec["warnings"]` (`add_sync_warning`, item 3.5). The table still completes (D2); the Sync Summary and the parsed run summary ("Warnings" column) show the warning.

```mermaid
flowchart TD
    L0["parse_liquid_cluster_expression (1124)"] --> L1{"mode"}
    L1 -- "NULL, empty or _AUTO_" --> LA["auto (D6)"]
    L1 -- "column list" --> LC["columns"]
    LA --> G["get_table_clustering (1090)<br/>DESCRIBE DETAIL"]
    LC --> G
    G --> G1{"read ok?"}
    G1 -- no --> E["warning, return False"]
    G1 -- "yes, auto mode" --> A1{"clusterByAuto already on?"}
    A1 -- yes --> NC["no change"]
    A1 -- no --> A2["ALTER TABLE ... CLUSTER BY AUTO"]
    G1 -- "yes, column mode" --> C1{"same columns, same order?"}
    C1 -- yes --> NC
    C1 -- no --> V0["get_table_column_types (1149)<br/>table schema"]
    V0 --> V1{"validate_cluster_columns (1167)<br/>columns exist, supported types,<br/>at most 4, no repeats or empty entries"}
    V1 -- "invalid or schema not read" --> E
    V1 -- valid --> C2["ALTER TABLE ... CLUSTER BY (cols)<br/>sync_rec cluster_keys_changed = True"]
    A2 -- "ALTER failed" --> E
    C2 -- "ALTER failed" --> E

    classDef warn fill:#fff3cd,stroke:#997404,color:#000
    class E warn
```

### `dedup_target_table` (2049)

Whole table on every sync, also when no rows were loaded (item 2.5). The older copies are removed with `MERGE ... WHEN MATCHED THEN DELETE` (item 2.6), which open-source Delta and Databricks both accept. Duplicates are found with `row_number()` and `max()` over the key, never `GROUP BY` or `DISTINCT` on the key: the primary keys are declared `RELY`, and Databricks then removes `GROUP BY <key> HAVING count(*) > 1` from the plan.

```mermaid
flowchart TD
    D0["get_tgt_pkey_column_names (1984)"] --> D1{"target primary key?"}
    D1 -- no --> SK["skip, return True"]
    D1 -- yes --> D2["get_insert_timestamp_column (1968)<br/>zdtim_created_utc"]
    D2 --> D3{"found?"}
    D3 -- no --> SKW["error, return False<br/>(table fails, 5.19)"]
    D3 -- yes --> Q["build_dedup_queries (1997)"]
    Q --> V["temp view: one row per duplicate key<br/>row_number() and max() over the key (2.6)"]
    V --> ST["stats: rows_to_delete, tied_keys<br/>(ties: warning, kept)"]
    ST --> R{"rows_to_delete > 0?"}
    R -- no --> NTD["log: Nothing to dedup"]
    R -- yes --> DEL["MERGE ... WHEN MATCHED THEN DELETE:<br/>rows older than the newest copy of their key"]
    DEL --> MET["get_operation_metrics_on_target_table (1338)<br/>MERGE metrics: numTargetRowsDeleted"]
    MET --> DV["drop view, log dedup time"]
    NTD --> DV
    DV --> OK["return True"]
    V -. error .-> FL["return False (table fails)"]
    ST -. error .-> FL
    DEL -. error .-> FL

    classDef fail fill:#f8d7da,stroke:#b02a37,color:#000
    classDef warn fill:#fff3cd,stroke:#997404,color:#000
    class FL,SKW fail
```

### `run_post_sync_sql` (1490)

```mermaid
flowchart TD
    P0["get_latest_table_version (1381)<br/>version before"] --> P1["exec_query (128): post_sync_sql"]
    P1 --> P2{"succeeded?"}
    P2 -- no --> PF["return False (logged; table not failed)"]
    P2 -- yes --> P3["log post_sync_sql_time_in_minutes"]
    P3 --> P4["get_latest_table_operation (1399)<br/>first WRITE/UPDATE/DELETE/MERGE after that version"]
    P4 --> P5{"commit found?"}
    P5 -- yes --> P6["operation_row_count (1428)<br/>log Post-sync SQL Metrics"]
    P5 -- no --> P7["log: no commit on the target table"]

    classDef warn fill:#fff3cd,stroke:#997404,color:#000
    class PF warn
```

## 6. Housekeeping: `vacuum_and_optimize` (1922)

Runs in `sync_sap_data_to_raw` only after a successful load, before "Sync completed" (D7). Failures are warnings.

```mermaid
flowchart TD
    H0["target_object_exists (499)"] --> H1{"table exists?"}
    H1 -- no --> HN["return True"]
    H1 -- yes --> H2{"cluster_keys_changed<br/>in this sync?"}
    H2 -- yes --> H3["OPTIMIZE table FULL (4.1)"]
    H2 -- no --> H4["OPTIMIZE table"]
    H3 --> H5["VACUUM table<br/>default retention, 7 days (5.17)"]
    H4 --> H5
    H5 --> H6["log optimize and vacuum times"]
```

## 7. Log parsing: `parse_sync_log` (2313)

Called in the `finally` block of `sync_sap_data_to_raw`; prints the run summary as CSV.

```mermaid
flowchart LR
    PL["parse_sync_log (2313)"] --> SEG["extract_sync_log_segments (2125)<br/>one segment per table, failed ones too"]
    SEG --> PS["parse_sync_log_segment (2184)<br/>status, times, counts"]
    PS --> JA["extract_json_after (2161)<br/>Sync Summary, Deduplication Metrics,<br/>Post-sync SQL Metrics"]
    PS --> FM["format_sync_log_metrics_df (2284)<br/>number and time formats"]
```

## 8. Shared helpers

| Function | Line | Role | Called by |
|---|---|---|---|
| `exec_query` | 128 | Runs a query with `spark.sql` (empty JDBC options) or over JDBC on HANA; logs errors; raises only with `raise_on_error`; binds `args` | 21 functions |
| `log_message` | 56 | Logs to the run logger, or prints when there is none | 17 functions |
| `add_sync_warning` | 70 | Logs a warning and adds it to `sync_rec["warnings"]` (item 3.5) | `sync_liquid_cluster` |
| `has_value` | 69 | Not NULL and not blank (one rule for config values, 5.1) | `is_incremental`, `add_additional_columns`, `build_where_clause_for_sync`, `run_post_sync_sql`, `sync_table_data`, `load_data_from_source_system` |
| `is_incremental` | 80 | `timestamp_expression` or `timestamp_query` set | `check_and_create_target_table`, `get_target_table_timestamp`, `load_data_from_source_system` |
| `escape_sql_string` | 116 | Escapes `\`, `'` and `"` in comments (5.15) | `create_target_table`, `add_target_table_comments`, `add_additional_columns` |
| `build_column_clause` | 430 | Column list or join text from the column map | `create_target_table_pkey`, `get_src_columns_as_list`, `get_src_pkey_columns_as_list`, `get_src_additional_columns_as_list` |
| `get_src_pkey_columns_as_list` | 2496 | Source key columns for `ORDER BY` | `build_read_order_by` |
| `get_operation_metrics_on_target_table` | 1338 | Metrics of the latest matching commit in `history(20)` | `sync_table_data`, `dedup_target_table` |
| `init_sync_rec` | 11 | Empty sync record per table | `sync_sap_data_to_raw` |
| `get_batch_size` | 95 | `batch_size`, or 1,000,000 when NULL or not positive (5.4) | `sync_table_data` |

`load_target_table_cluster_columns` and the two cluster columns of the column map were removed on 2026-12-18 (owner request). Clustering is read only by `get_table_clustering` (`DESCRIBE DETAIL`) in `sync_liquid_cluster`.

# Databricks notebook source
# Dev sync of one table (default acdoca, owner request 2026-12-21) through sync_sap_data_to_raw, limited to that
# table in memory (the other rows of the category are not synced; no config row is changed). LOADS DATA into the
# table and updates its timestamps row. Works when the table does not exist yet (it is created by the sync).
# Checks: run returned True; table completed; when created by this run: CREATE TABLE first, primary key from
# post_creation_sql; the read is ordered by the target key when the source has none (2.4); the filter uses the
# stored timestamp moved back by timestamp_adjustment_minutes; rows read = rows inserted, and the table holds
# the rows before plus the inserted rows minus the de-duplicated rows; the timestamps row holds the new source
# maximum; no key keeps an older copy.
# Clustering expectations come from the current liquid_cluster_expression and the table's clustering before the
# sync (items 3.2, 3.5, 4.1, D6): NULL/_AUTO_ -> automatic clustering, CLUSTER BY only if it was off; an invalid
# column list -> exactly the warning the module builds for it, clustering unchanged, no CLUSTER BY; a valid list
# -> clustered by it, CLUSTER BY and OPTIMIZE FULL only when the keys changed in this sync, no warning.
# Requires the HANA JDBC driver (ngdbc.jar).

import glob, json, os, re, sys

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
deploy_root = "/Workspace" + os.path.dirname(os.path.dirname(notebook_path))
if deploy_root not in sys.path:
    sys.path.insert(0, deploy_root)

dbutils.widgets.text("catalog_name", "bi_test.db_jobctl")
dbutils.widgets.text("source_type", "saphana")
dbutils.widgets.text("source_system", "s4p")
dbutils.widgets.text("data_sync_category", "ACCT")
dbutils.widgets.text("data_sync_frequency", "IntraDaily")
dbutils.widgets.text("table", "acdoca")

# COMMAND ----------

import sap_databricks_sync_sdk.src.dataIngestionFramework as dif

catalog_name = dbutils.widgets.get("catalog_name")
source_type = dbutils.widgets.get("source_type")
source_system = dbutils.widgets.get("source_system")
category = dbutils.widgets.get("data_sync_category")
frequency = dbutils.widgets.get("data_sync_frequency")
target = dbutils.widgets.get("table").strip()

real_source_system_init = dif.source_system_init
rows = [r for r in real_source_system_init(spark, catalog_name, source_type, source_system, category, frequency)
        if r.target_table == target]
assert len(rows) == 1, f"expected one {category}/{frequency} config row for {target}, found {len(rows)}"
r = rows[0]
name = f"{r.target_catalog}.{r.target_schema}.{r.target_table}"
ts_table = f"{r.dif_timestamps_catalog_schema}.{r.source_type}_{r.source_system}_timestamps"
ts_where = f"target_catalog = '{r.target_catalog}' AND target_schema = '{r.target_schema}' AND target_table = '{r.target_table}'"


def ts_row():
    row = spark.sql(f"SELECT timestamp1, timestamp2 FROM {ts_table} WHERE {ts_where}").first()
    return (row.timestamp1, row.timestamp2) if row else None


existed_before = spark.catalog.tableExists(name)
version_before = spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").first().version if existed_before else -1
ts_before = ts_row()
rows_before = spark.table(name).count() if existed_before else 0
clustering_before = dif.get_table_clustering(spark, name) if existed_before else (False, [])
expected_from = dif.adjust_timestamp_value(str(ts_before[0]), r.timestamp_adjustment_minutes) \
    if ts_before and ts_before[0] and r.timestamp_adjustment_minutes else (ts_before[0] if ts_before else None)

dif.source_system_init = lambda *a, **k: [x for x in real_source_system_init(*a, **k) if x.target_table == target]
log_dir = f"/dbfs/tmp/{source_type}_{source_system}"
prefix = f"{source_system}_to_databricks_{category}_{frequency}"
try:
    status = dif.sync_sap_data_to_raw(spark, catalog_name, source_type, source_system, category, frequency)
finally:
    dif.source_system_init = real_source_system_init

log_path = sorted(glob.glob(f"{log_dir}/{prefix}_*.log"), key=os.path.getmtime)[-1]
log_text = open(log_path, encoding="utf-8").read()
srow = {x["Target Table"]: x for x in dif.parse_sync_log(log_path, format_output=False).to_dict("records")}.get(name, {})

exists = spark.catalog.tableExists(name)
history = spark.sql(f"DESCRIBE HISTORY {name}").filter(f"version > {version_before}").orderBy("version").collect() if exists else []
ops = [(h.operation, (h.operationParameters or {}).get("isFull")) for h in history]
pk = [x[0] for x in spark.sql(f"""
    SELECT kcu.column_name FROM {r.target_catalog}.information_schema.table_constraints tc
    JOIN {r.target_catalog}.information_schema.key_column_usage kcu
      ON tc.constraint_name = kcu.constraint_name AND tc.table_schema = kcu.table_schema AND tc.table_name = kcu.table_name
    WHERE tc.constraint_type = 'PRIMARY KEY' AND tc.table_schema = '{r.target_schema}' AND tc.table_name = '{r.target_table}'
    ORDER BY kcu.ordinal_position""").collect()] if exists else []
pcs_key = re.search(r"primary key\s*\(([^)]*)\)", r.post_creation_sql or "", re.IGNORECASE)
pcs_key = [c.strip().strip("`") for c in pcs_key.group(1).split(",")] if pcs_key else []
table_rows = spark.table(name).count() if exists else None
clustering = dif.get_table_clustering(spark, name) if exists else None
ts_after = ts_row()
inserted, read = srow.get("Records Inserted"), srow.get("Records Read")
dedup = int(srow.get("Deduplicated Rows") or 0)          # the parser returns the MERGE metric as text

# Expected clustering outcome, derived from the config value and the table as it was before the sync (item 3.5,
# D6, 4.1). The column list is checked against the table schema after the sync (a new table only gets its
# columns in the sync); validate_cluster_columns itself is covered by the unit tests (U15).
mode, cluster_columns = dif.parse_liquid_cluster_expression(r.liquid_cluster_expression)
mode = "auto" if mode == "none" else mode
problems = dif.validate_cluster_columns(r.liquid_cluster_expression, dif.get_table_column_types(spark, name)) \
    if exists and mode == "columns" else []
if mode == "auto":
    expected_clustering = (True, None)                   # clusterByAuto on; the keys are chosen by Databricks
    expect_cluster_by = not clustering_before[0]
    expected_warning = None
elif problems:
    expected_clustering = clustering_before              # an invalid list is not applied
    expect_cluster_by = False
    expected_warning = (f"Liquid clustering for {name} not changed: liquid_cluster_expression "
                        f"'{r.liquid_cluster_expression}' is not valid: {'; '.join(problems)}. Fix the config row.")
else:
    expected_clustering = (False, [c.lower() for c in cluster_columns])
    expect_cluster_by = clustering_before[0] or [c.lower() for c in clustering_before[1]] != expected_clustering[1]
    expected_warning = None
expect_full = mode == "columns" and not problems and expect_cluster_by   # OPTIMIZE FULL only when the keys changed
cluster_by_ops = [op for op, _ in ops if op == "CLUSTER BY"]
full_ops = [op for op, full in ops if op == "OPTIMIZE" and full == "true"]
clustering_now = (clustering[0], None if clustering[0] and expected_clustering[1] is None
                  else [c.lower() for c in clustering[1]]) if clustering else None
expected_clustering_cmp = (expected_clustering[0], None if expected_clustering[1] is None
                           else [c.lower() for c in expected_clustering[1]])
older_copies = None
if exists and pk:
    key_expr = "concat_ws(chr(0), " + ", ".join(f"cast(`{c}` AS string)" for c in pk) + ")"
    older_copies = spark.sql(f"""SELECT count(*) FROM (SELECT {key_expr} AS k FROM {name}
        GROUP BY {key_expr} HAVING count(*) > 1 AND min(zdtim_created_utc) < max(zdtim_created_utc))""").first()[0]

checks = {
    "run_returned_true": status is True,
    "table_completed": srow.get("Sync Status") == "completed" and srow.get("Error") is None,
    "table_created_by_this_run": existed_before or (bool(ops) and ops[0][0] == "CREATE TABLE"),
    "primary_key_from_post_creation_sql": not pcs_key or [c.lower() for c in pk] == [c.lower() for c in pcs_key],
    "read_ordered_by_target_key": not pcs_key or f"is ordered by its primary key ({', '.join(pk)})" in log_text,
    "filter_uses_adjusted_timestamp": expected_from is None or str(expected_from) in (srow.get("Filter Expression") or ""),
    "rows_read_equal_rows_inserted": isinstance(inserted, (int, float)) and inserted == read,   # 0 is valid for an incremental sync
    # wipeNload truncates first; otherwise the rows before plus the inserted rows minus the older copies de-dup removed
    "table_rows_match": table_rows is not None and table_rows == (0 if srow.get("Load Type") == "wipeNload" else rows_before)
                        + (inserted or 0) - dedup,
    "warnings_match_config": (srow.get("Warnings") or None) == expected_warning,
    "clustering_matches_expected": clustering_now == expected_clustering_cmp,
    "cluster_by_only_when_needed": len(cluster_by_ops) == (1 if expect_cluster_by else 0),
    "optimize_full_only_when_keys_changed": len(full_ops) == (1 if expect_full else 0),
    "timestamps_row_updated": ts_after is not None and ts_after[0] is not None
        and str(ts_after[0]) == str(srow.get("Source Timestamp1")) and (ts_before[0] is None or str(ts_after[0]) >= str(ts_before[0])),
    "no_older_copies": older_copies in (None, 0),
}
details = {"log": log_path, "table": name, "existed_before": existed_before, "timestamps_before": ts_before,
           "expected_filter_from": expected_from, "timestamps_after": ts_after, "operations": ops, "pk": pk,
           "post_creation_sql_key": pcs_key, "rows_before": rows_before, "table_rows": table_rows,
           "keys_with_older_copies": older_copies, "liquid_cluster_expression": r.liquid_cluster_expression,
           "expected": {"mode": mode, "problems": problems, "warning": expected_warning,
                        "clustering": expected_clustering, "cluster_by": expect_cluster_by, "optimize_full": expect_full},
           "clustering_before": clustering_before, "clustering_after": clustering,
           "summary": {k: srow.get(k) for k in ("Sync Status", "Error", "Warnings", "Load Type", "Filter Expression",
                                               "Records Read", "Records Inserted", "Deduplicated Rows",
                                               "Source Timestamp1", "Target Adjusted Timestamp1", "Source Table Record Count",
                                               "Target Table Record Count", "Sync Time (min)", "Dedup Time (min)",
                                               "Optimize Time (min)", "Vacuum Time (min)")}}
result = {"passed": all(checks.values()), "checks": checks, "details": details}
print(json.dumps(result, indent=2, default=str))
if not result["passed"]:
    raise AssertionError(json.dumps(result, default=str))
dbutils.notebook.exit(json.dumps(result, default=str))

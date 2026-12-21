# Databricks notebook source
# Dev sync of one table (default acdoca, owner request 2026-12-21) through sync_sap_data_to_raw, limited to that
# table in memory (the other rows of the category are not synced; no config row is changed). LOADS DATA into the
# table and updates its timestamps row. Works when the table does not exist yet (it is created by the sync).
# Checks: run returned True; table completed; when created by this run: CREATE TABLE first, primary key from
# post_creation_sql; the read is ordered by the target key when the source has none (2.4); the filter uses the
# stored timestamp moved back by timestamp_adjustment_minutes; rows read = rows inserted, and the table holds
# rows inserted minus de-duplicated rows; the expected clustering warning (item 3.5) is in the parsed summary
# and the table's clustering was not changed; no OPTIMIZE FULL; the timestamps row holds the new source maximum;
# no key keeps an older copy. Requires the HANA JDBC driver (ngdbc.jar).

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
dbutils.widgets.text("expected_warning", "not a column of the table: GHAJR")

# COMMAND ----------

import sap_databricks_sync_sdk.src.dataIngestionFramework as dif

catalog_name = dbutils.widgets.get("catalog_name")
source_type = dbutils.widgets.get("source_type")
source_system = dbutils.widgets.get("source_system")
category = dbutils.widgets.get("data_sync_category")
frequency = dbutils.widgets.get("data_sync_frequency")
target = dbutils.widgets.get("table").strip()
expected_warning = dbutils.widgets.get("expected_warning").strip()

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
dedup = srow.get("Deduplicated Rows") or 0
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
    "rows_read_equal_rows_inserted": isinstance(inserted, (int, float)) and inserted > 0 and inserted == read,
    "table_rows_match": table_rows is not None and (table_rows == inserted - dedup if not existed_before else True),
    "expected_warning_in_summary": not expected_warning or expected_warning in (srow.get("Warnings") or ""),
    "clustering_not_changed_by_invalid_expression": not expected_warning or
        (all(op != "CLUSTER BY" for op, _ in ops) and (existed_before or clustering == (False, []))),
    "no_optimize_full": all(full != "true" for op, full in ops if op == "OPTIMIZE"),
    "timestamps_row_updated": ts_after is not None and ts_after[0] is not None
        and str(ts_after[0]) == str(srow.get("Source Timestamp1")) and (ts_before[0] is None or str(ts_after[0]) >= str(ts_before[0])),
    "no_older_copies": older_copies in (None, 0),
}
details = {"log": log_path, "table": name, "existed_before": existed_before, "timestamps_before": ts_before,
           "expected_filter_from": expected_from, "timestamps_after": ts_after, "operations": ops, "pk": pk,
           "post_creation_sql_key": pcs_key, "table_rows": table_rows, "clustering": clustering,
           "keys_with_older_copies": older_copies, "liquid_cluster_expression": r.liquid_cluster_expression,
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

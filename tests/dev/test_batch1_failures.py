# Databricks notebook source
# Integration test for fix-plan batch 1 (I9): a failed table must not hide the tables after it,
# and the run must report failure.
#
# Injects a failure for one table (widget fail_table) by replacing load_source_table_columns
# for that table only. No config rows are changed. The other tables in the category are
# loaded normally, so this LOADS DATA into their target tables.
# Requires the HANA JDBC driver (ngdbc.jar) on the cluster.

import glob, json, os, sys

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
deploy_root = "/Workspace" + os.path.dirname(os.path.dirname(notebook_path))
if deploy_root not in sys.path:
    sys.path.insert(0, deploy_root)

dbutils.widgets.text("catalog_name", "bi_test.db_jobctl")
dbutils.widgets.text("source_type", "saphana")
dbutils.widgets.text("source_system", "s4p")
dbutils.widgets.text("data_sync_category", "MISC")
dbutils.widgets.text("data_sync_frequency", "IntraDaily")
dbutils.widgets.text("fail_table", "tj30")

# COMMAND ----------

import sap_databricks_sync_sdk.src.dataIngestionFramework as dif

catalog_name = dbutils.widgets.get("catalog_name")
source_type = dbutils.widgets.get("source_type")
source_system = dbutils.widgets.get("source_system")
category = dbutils.widgets.get("data_sync_category")
frequency = dbutils.widgets.get("data_sync_frequency")
fail_table = dbutils.widgets.get("fail_table")

expected_tables = [r.target_table for r in dif.source_system_init(spark, catalog_name, source_type, source_system, category, frequency)]
assert fail_table in expected_tables, f"{fail_table} is not in category {category}: {expected_tables}"
assert expected_tables.index(fail_table) < len(expected_tables) - 1, "fail_table must not be the last table"

real_load_source_table_columns = dif.load_source_table_columns

def failing_load_source_table_columns(dif_spark, jdbc_options, df_tbl2sync, lg=None):
    if df_tbl2sync.target_table == fail_table:
        raise RuntimeError(f"injected failure for {fail_table} (test_batch1_failures)")
    return real_load_source_table_columns(dif_spark, jdbc_options, df_tbl2sync, lg)

dif.load_source_table_columns = failing_load_source_table_columns

log_dir = f"/dbfs/tmp/{source_type}_{source_system}"
prefix = f"{source_system}_to_databricks_{category}_{frequency}"
before = set(glob.glob(f"{log_dir}/{prefix}_*.log"))

status = dif.sync_sap_data_to_raw(spark, catalog_name, source_type, source_system, category, frequency)

# COMMAND ----------

new_logs = sorted(set(glob.glob(f"{log_dir}/{prefix}_*.log")) - before, key=os.path.getmtime)
log_path = new_logs[-1] if new_logs else sorted(glob.glob(f"{log_dir}/{prefix}_*.log"), key=os.path.getmtime)[-1]
df = dif.parse_sync_log(log_path, format_output=False)
rows = df.to_dict(orient="records")
by_table = {r["Target Table"].split(".")[-1]: r for r in rows}
log_text = open(log_path, encoding="utf-8").read()

checks = {
    "run_returned_false": status is False,
    "all_tables_in_summary": sorted(by_table) == sorted(expected_tables),
    "failed_table_status": by_table.get(fail_table, {}).get("Sync Status") == "failed",
    "failed_table_error": "injected failure" in str(by_table.get(fail_table, {}).get("Error")),
    "other_tables_completed": all(by_table.get(t, {}).get("Sync Status") == "completed" for t in expected_tables if t != fail_table),
    "failed_tables_line": any("Failed tables:" in line and f".{fail_table}" in line for line in log_text.splitlines()),
}
result = {"passed": all(checks.values()), "checks": checks, "log_path": log_path,
          "summary": [{k: r.get(k) for k in ("Target Table", "Sync Status", "Error", "Records Inserted")} for r in rows]}
print(json.dumps(result, indent=2, default=str))
if not result["passed"]:
    raise AssertionError(json.dumps(result, default=str))
dbutils.notebook.exit(json.dumps(result, default=str))

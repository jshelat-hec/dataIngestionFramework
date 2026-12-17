# Databricks notebook source
# Integration test for fix-plan items 2.3 and 4.2 on real loads from HANA (category MISC by default).
#
# 2.3: the TRUNCATE for one wipeNload table (widget fail_table) is made to fail for real: the statement is
#      redirected to a table that does not exist, so Spark raises its own error. Checks: the run returns False,
#      the table is reported failed with an error naming the TRUNCATE step, an error line with the TRUNCATE
#      query is logged, no rows are written to the table (no new WRITE/TRUNCATE in its Delta history, row count
#      unchanged), and the other tables still complete.
# 4.2: for every table that completed, the logged "Records Inserted" equals the sum of numOutputRows of the
#      WRITE commits made in this run (metrics read from history(20), latest WRITE).
#
# No config rows are changed. The other tables in the category are loaded normally, so this LOADS DATA.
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

config_rows = dif.source_system_init(spark, catalog_name, source_type, source_system, category, frequency)
by_name = {r.target_table: r for r in config_rows}
assert fail_table in by_name, f"{fail_table} is not in category {category}: {list(by_name)}"
assert by_name[fail_table].load_type == "wipeNload", f"{fail_table} must be a wipeNload table"

def table_name(r):
    return f"{r.target_catalog}.{r.target_schema}.{r.target_table}"

fail_name = table_name(by_name[fail_table])
missing_name = f"{fail_name}_zz_dif_no_such_table"
assert not spark.catalog.tableExists(missing_name), f"{missing_name} must not exist"

real_exec_query = dif.exec_query
def failing_truncate_exec_query(dif_spark, jdbc_option, query_str, lg=None, raise_on_error=False):
    if not jdbc_option and query_str.strip().lower() == f"truncate table {fail_name}".lower():
        query_str = f"truncate table {missing_name}"        # real Spark error: table not found
    return real_exec_query(dif_spark, jdbc_option, query_str, lg, raise_on_error)
dif.exec_query = failing_truncate_exec_query

def last_version(name):
    return spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").first()["version"]

start_versions = {table_name(r): last_version(table_name(r)) for r in config_rows}
fail_rows_before = spark.table(fail_name).count()

log_dir = f"/dbfs/tmp/{source_type}_{source_system}"
prefix = f"{source_system}_to_databricks_{category}_{frequency}"
before_logs = set(glob.glob(f"{log_dir}/{prefix}_*.log"))

status = dif.sync_sap_data_to_raw(spark, catalog_name, source_type, source_system, category, frequency)
dif.exec_query = real_exec_query

# COMMAND ----------

new_logs = sorted(set(glob.glob(f"{log_dir}/{prefix}_*.log")) - before_logs, key=os.path.getmtime)
log_path = new_logs[-1] if new_logs else sorted(glob.glob(f"{log_dir}/{prefix}_*.log"), key=os.path.getmtime)[-1]
log_text = open(log_path, encoding="utf-8").read()
parsed = {row["Target Table"]: row for row in dif.parse_sync_log(log_path, format_output=False).to_dict(orient="records")}

def history_since(name, version):
    return spark.sql(f"DESCRIBE HISTORY {name}").filter(f"version > {version}").orderBy("version").collect()

fail_ops = [h["operation"] for h in history_since(fail_name, start_versions[fail_name])]
fail_row = parsed.get(fail_name, {})
checks = {
    "run_returned_false": status is False,
    "2_3_failed_table_status": fail_row.get("Sync Status") == "failed",
    "2_3_error_names_truncate_step": "truncate target table" in str(fail_row.get("Error")),
    "2_3_error_line_with_truncate_query": any("Level: ERROR" in line and f"Query: truncate table {missing_name}" in line
                                              for line in log_text.splitlines()),
    "2_3_summary_logged_as_error": any("Level: ERROR" in line and "Sync Summary:" in line for line in log_text.splitlines()),
    "2_3_no_write_or_truncate_on_failed_table": not any(op in ("WRITE", "TRUNCATE") for op in fail_ops),
    "2_3_failed_table_rows_unchanged": spark.table(fail_name).count() == fail_rows_before,
    "2_3_failed_tables_line": any("Failed tables:" in line and fail_name in line for line in log_text.splitlines()),
}

tables_out = [{"table": fail_name, "operations": fail_ops, "rows_before": fail_rows_before,
               "summary": {k: fail_row.get(k) for k in ("Sync Status", "Error", "Records Inserted")}}]
for r in config_rows:
    name = table_name(r)
    if name == fail_name:
        continue
    hist = history_since(name, start_versions[name])
    written = sum(int((h["operationMetrics"] or {}).get("numOutputRows", 0)) for h in hist if h["operation"] == "WRITE")
    row = parsed.get(name, {})
    checks[f"{r.target_table}.completed"] = row.get("Sync Status") == "completed"
    checks[f"{r.target_table}.4_2_records_inserted_matches_write_commits"] = int(row.get("Records Inserted") or 0) == written
    tables_out.append({"table": name, "operations": [h["operation"] for h in hist], "written_by_history": written,
                       "summary": {k: row.get(k) for k in ("Sync Status", "Error", "Records Inserted")}})

result = {"passed": all(checks.values()), "checks": checks, "log_path": log_path, "tables": tables_out}
print(json.dumps(result, indent=2, default=str))
if not result["passed"]:
    raise AssertionError(json.dumps(result, default=str))
dbutils.notebook.exit(json.dumps(result, default=str))

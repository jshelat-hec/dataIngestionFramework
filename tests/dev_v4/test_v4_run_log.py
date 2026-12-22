# Databricks notebook source
# Dev test for version 4, item 4.5 (version4/version4_fix_plan.md): the run log table.
#
# Part A (before the sync): two old records (400 days) are added to the log table: one with the MISC run
#     parameters and one with category ZZ_V4_TEST.
# Part B: sync_sap_data_to_raw for category MISC (tj30, tj30t; wipeNload, about 1,600 rows), output captured.
#     Checks: the run returned True; exactly one run record and one table record per table, all with the same
#     run_id; table records completed with rows, counts, housekeeping times, clustering and their own log lines
#     (the real caller in each line, not log_message); the run record has the counts, the job and task run ids
#     and the run-level lines; the output has the log lines and the run summary; the retention DELETE removed the
#     old MISC record and kept the ZZ_V4_TEST one.
# Part C: a run that finds no tables (category ZZ_V4_NOSUCH) returns False and writes one failed run record.
# At the end all test records (run_id zz_v4_*, category ZZ_V4_NOSUCH) are deleted again.
# LOADS DATA into tj30 and tj30t. Requires the HANA JDBC driver (ngdbc.jar) on the cluster.

import contextlib, io, json, os, sys
from datetime import datetime, timedelta, timezone

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
deploy_root = "/Workspace" + os.path.dirname(os.path.dirname(notebook_path))
if deploy_root not in sys.path:
    sys.path.insert(0, deploy_root)

dbutils.widgets.text("catalog_name", "bi_test.db_jobctl")
dbutils.widgets.text("source_type", "saphana")
dbutils.widgets.text("source_system", "s4p")

# COMMAND ----------

import sap_databricks_sync_sdk.src.dataIngestionFramework as dif

catalog_name = dbutils.widgets.get("catalog_name")
source_type = dbutils.widgets.get("source_type")
source_system = dbutils.widgets.get("source_system")
checks, details = {}, {}

log_table = dif.get_dif_logs_table_name(spark, catalog_name, source_type, source_system)
checks["log_table_configured"] = log_table == "bi_test.db_jobctl.dif_sync_log"
detail = spark.sql(f"DESCRIBE DETAIL {log_table}").first().asDict()
checks["log_table_cluster_by_auto"] = str(detail.get("clusterByAuto")).lower() == "true"
context = dif.get_run_context(spark)
details["context"] = context

# ---------------------------------------------------------------- Part A: old records for the retention check
old = datetime.now(timezone.utc) - timedelta(days=400)
base = {"source_type": source_type, "source_system": source_system, "run_data_sync_frequency": "IntraDaily",
        "record_type": "run", "logged_at_utc": old, "run_status": "completed"}
checks["A_old_records_written"] = dif.write_log_records(spark, log_table, [
    dict(base, run_id="zz_v4_old_misc", run_data_sync_category="MISC"),
    dict(base, run_id="zz_v4_old_other", run_data_sync_category="ZZ_V4_TEST")])

# ---------------------------------------------------------------- Part B: MISC sync
test_start = datetime.now(timezone.utc)
config_rows = dif.source_system_init(spark, catalog_name, source_type, source_system, "MISC", "IntraDaily")
output = io.StringIO()
with contextlib.redirect_stdout(output):
    status = dif.sync_sap_data_to_raw(spark, catalog_name, source_type, source_system, "MISC", "IntraDaily")
out = output.getvalue()
print(out[-4000:])

def micros(ts):
    return int(ts.timestamp() * 1_000_000)


rows = [r.asDict(recursive=True) for r in spark.sql(
    f"SELECT * FROM {log_table} WHERE source_type = :st AND source_system = :ss AND run_data_sync_category = 'MISC' "
    f"AND unix_micros(logged_at_utc) >= :start", args={"st": source_type, "ss": source_system,
                                                       "start": micros(test_start)}).collect()]
run_ids = {r["run_id"] for r in rows}
runs = [r for r in rows if r["record_type"] == "run"]
tables = {r["target_table"]: r for r in rows if r["record_type"] == "table"}
expected_tables = {r.target_table: r for r in config_rows}
checks.update({
    "B_run_returned_true": status is True,
    "B_one_run_id": len(run_ids) == 1,
    "B_one_run_record": len(runs) == 1,
    "B_one_record_per_table": sorted(tables) == sorted(expected_tables),
})
for name, r in tables.items():
    cfg = expected_tables[name]
    full = f"{cfg.target_catalog}.{cfg.target_schema}.{name}"
    count = spark.table(full).count()
    mode, columns = dif.parse_liquid_cluster_expression(cfg.liquid_cluster_expression)
    expected_clustering = "AUTO" if mode in ("none", "auto") else ", ".join(columns)
    msgs = r["log_messages"] or []
    texts = [m["message"] for m in msgs]
    other = [t for t in expected_tables if t != name]
    checks.update({
        f"B_{name}_completed": r["sync_status"] == "completed" and r["error"] is None and r["failed_step"] is None,
        f"B_{name}_rows": r["load_type"] == "wipeNload" and r["records_inserted"] > 0
                          and r["records_inserted"] == r["tgt_table_record_count"] == count,
        f"B_{name}_config_values": (r["sync_order"], r["table_data_sync_category"], r["source_table"],
                                    r["timestamp_adjustment_minutes"]) ==
                                   (cfg.sync_order, cfg.data_sync_category, cfg.source_table, cfg.timestamp_adjustment_minutes),
        f"B_{name}_times": r["table_start_utc"] <= r["table_end_utc"] and r["sync_time_in_minutes"] is not None
                           and r["sync_time_in_minutes"] <= r["table_time_in_minutes"]
                           and r["optimize_time_in_minutes"] is not None and r["vacuum_time_in_minutes"] is not None
                           and r["cluster_keys_changed"] is False and r["table_time_in_minutes"] > 0,
        f"B_{name}_batches": r["batches"] >= 1 and r["batch_size"] == dif.get_batch_size(cfg),
        f"B_{name}_clustering": r["clustering_after"] == expected_clustering,
        f"B_{name}_own_log_lines": bool(texts) and texts[0] == f"Sync started for table: {full}"
                                   and any(t == f"Sync completed for table: {full}" for t in texts)
                                   and not any(t == f"Sync started for table: {cfg.target_catalog}.{cfg.target_schema}.{o}"
                                               for o in other for t in texts),     # exact: tj30 is a prefix of tj30t
        f"B_{name}_real_caller": all(m["function"] != "log_message" for m in msgs)
                                 and any(m["function"] == "sync_table_data" for m in msgs),
        f"B_{name}_no_warnings": not r["warnings"],
    })
    details[f"B_{name}"] = {k: r[k] for k in ("records_inserted", "tgt_table_record_count", "table_time_in_minutes",
                                              "optimize_time_in_minutes", "vacuum_time_in_minutes", "clustering_after",
                                              "batches", "batch_size", "sync_time_in_minutes", "table_start_utc")}
    details[f"B_{name}"]["lines"] = len(msgs)
    details[f"B_{name}"]["functions"] = sorted({m["function"] for m in msgs})
if runs:
    run = runs[0]
    run_texts = [m["message"] for m in run["log_messages"] or []]
    checks.update({
        "B_run_record": (run["run_status"], run["tables_total"], run["error"]) ==
                        ("completed", len(expected_tables), None) and not run["failed_tables"],
        "B_run_ids": (run["job_id"], run["job_run_id"], run["task_run_id"]) ==
                     (context["job_id"], context["job_run_id"], context["task_run_id"]) and run["task_run_id"] is not None,
        "B_run_by": run["run_by"] is not None,
        "B_run_lines": any(t.startswith("Data sync started") for t in run_texts)
                       and not any(t.startswith("Sync started for table") for t in run_texts),
        "B_run_time": run["run_start_utc"] <= run["run_end_utc"] and run["run_time_in_minutes"] >= 0,
    })
    details["B_run"] = {k: run[k] for k in ("run_id", "job_id", "job_run_id", "task_run_id", "run_by",
                                            "run_time_in_minutes", "tables_total")}
checks["B_output_has_lines_and_summary"] = "Function: sync_sap_data_to_raw" in out and "Run summary:" in out \
    and all(f".{t}" in out.split("Run summary:")[-1] for t in expected_tables)
left = {r.run_id for r in spark.sql(f"SELECT run_id FROM {log_table} WHERE run_id LIKE 'zz_v4_old_%'").collect()}
checks["B_retention_deleted_only_old_misc"] = left == {"zz_v4_old_other"}
details["B_retention_left"] = sorted(left)

# ---------------------------------------------------------------- Part C: run that finds no tables
c_start = datetime.now(timezone.utc)
with contextlib.redirect_stdout(io.StringIO()):
    c_status = dif.sync_sap_data_to_raw(spark, catalog_name, source_type, source_system, "ZZ_V4_NOSUCH", "IntraDaily")
c_rows = [r.asDict() for r in spark.sql(
    f"SELECT record_type, run_status, error, tables_total, size(failed_tables) AS tables_failed FROM {log_table} "
    f"WHERE run_data_sync_category = 'ZZ_V4_NOSUCH' AND unix_micros(logged_at_utc) >= :start",
    args={"start": micros(c_start)}).collect()]
checks["C_returned_false"] = c_status is False
checks["C_one_failed_run_record"] = c_rows == [{"record_type": "run", "run_status": "failed",
                                                "error": "No tables found for synchronization.",
                                                "tables_total": 0, "tables_failed": 0}]
details["C"] = c_rows

# ---------------------------------------------------------------- clean up the test records
spark.sql(f"DELETE FROM {log_table} WHERE run_id LIKE 'zz_v4_%' OR run_data_sync_category = 'ZZ_V4_NOSUCH'")
checks["test_records_removed"] = spark.sql(
    f"SELECT count(*) FROM {log_table} WHERE run_id LIKE 'zz_v4_%' OR run_data_sync_category = 'ZZ_V4_NOSUCH'").first()[0] == 0

result = {"passed": all(checks.values()), "checks": checks, "details": details}
print(json.dumps(result, indent=2, default=str))
if not result["passed"]:
    raise AssertionError(json.dumps(result, default=str))
dbutils.notebook.exit(json.dumps(result, default=str))

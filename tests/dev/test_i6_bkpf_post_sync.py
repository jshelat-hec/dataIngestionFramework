# Databricks notebook source
# Integration test I6 (post_sync_sql part) with the real bkpf config row.
#
# Runs sync_sap_data_to_raw for the bkpf row only (category ACCT; the other ACCT rows, including bseg and acdoca,
# are left out in memory; no config row is changed). bkpf loads incrementally, then its post_sync_sql runs:
#     delete from bi_test.db_jobctl.bseg as dtl where not exists (select 1 from bi_test.db_jobctl.bkpf as hdr ...)
# The SQL changes bseg, not bkpf, so run_post_sync_sql finds no commit on the target table (bkpf).
# Checks: the run returns True; bkpf completed; the log has the post-sync completion line with its time and the
# "no ... commit on the target table" line, and no post-sync metrics for bkpf; the parsed summary has the post-sync
# time and no post-sync rows; the post-sync lines come after de-dup and before housekeeping and "Sync completed";
# bseg got exactly one new commit, a DELETE whose numDeletedRows equals the drop in the bseg row count; afterwards
# no bseg row is without a bkpf header.
# This LOADS DATA into bkpf and DELETES rows from bseg (version before the run is reported, for RESTORE).
# Requires the HANA JDBC driver (ngdbc.jar) on the cluster.

import glob, json, os, sys

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
deploy_root = "/Workspace" + os.path.dirname(os.path.dirname(notebook_path))
if deploy_root not in sys.path:
    sys.path.insert(0, deploy_root)

dbutils.widgets.text("catalog_name", "bi_test.db_jobctl")
dbutils.widgets.text("source_type", "saphana")
dbutils.widgets.text("source_system", "s4p")
dbutils.widgets.text("table", "bkpf")
dbutils.widgets.text("detail_table", "bseg")

# COMMAND ----------

import sap_databricks_sync_sdk.src.dataIngestionFramework as dif

catalog_name = dbutils.widgets.get("catalog_name")
source_type = dbutils.widgets.get("source_type")
source_system = dbutils.widgets.get("source_system")
table = dbutils.widgets.get("table")
detail_table = dbutils.widgets.get("detail_table")
frequency = "IntraDaily"
checks, details = {}, {}

real_source_system_init = dif.source_system_init
rows = [r for r in real_source_system_init(spark, catalog_name, source_type, source_system, "%", frequency)
        if r.target_table == table]
assert len(rows) == 1, f"expected one config row for {table}"
row = rows[0]
category = row.data_sync_category
target = f"{row.target_catalog}.{row.target_schema}.{row.target_table}"
detail = f"{row.target_catalog}.{row.target_schema}.{detail_table}"
assert dif.has_value(row.post_sync_sql) and detail in row.post_sync_sql, f"{table} post_sync_sql must change {detail}"

orphans_sql = (f"SELECT count(*) FROM {detail} AS dtl WHERE NOT EXISTS (SELECT 1 FROM {target} AS hdr "
               f"WHERE hdr.MANDT = dtl.MANDT AND hdr.BUKRS = dtl.BUKRS AND hdr.BELNR = dtl.BELNR AND hdr.GJAHR = dtl.GJAHR)")
detail_version_before = spark.sql(f"DESCRIBE HISTORY {detail} LIMIT 1").first()["version"]
detail_rows_before = spark.table(detail).count()
target_rows_before = spark.table(target).count()
details["before"] = {"detail_version": detail_version_before, "detail_rows": detail_rows_before,
                     "target_rows": target_rows_before, "detail_rows_without_header": spark.sql(orphans_sql).first()[0]}

dif.source_system_init = lambda *a, **k: [r for r in real_source_system_init(*a, **k) if r.target_table == table]
try:
    status = dif.sync_sap_data_to_raw(spark, catalog_name, source_type, source_system, category, frequency)
finally:
    dif.source_system_init = real_source_system_init

log_path = sorted(glob.glob(f"/dbfs/tmp/{source_type}_{source_system}/{source_system}_to_databricks_{category}_{frequency}_*.log"),
                  key=os.path.getmtime)[-1]
log_text = open(log_path, encoding="utf-8").read()
lines = log_text.splitlines()
summary = dif.parse_sync_log(log_path, format_output=False)
srow = summary[summary["Target Table"] == target].to_dict("records")
srow = srow[0] if srow else {}


def first_line(text):
    return next((i for i, l in enumerate(lines) if text in l), None)


done_line = first_line(f"Post-sync SQL for {target} completed: post_sync_sql_time_in_minutes")
no_commit_line = first_line(f"Post-sync SQL for {target}: no WRITE/UPDATE/DELETE/MERGE commit on the target table.")
dedup_line = first_line(f"Deduplication for {target} completed") or first_line(f"No rows loaded into {target} in this run")
housekeeping_line = first_line(f"OPTIMIZE for {target} completed")
completed_line = first_line(f"Sync completed for table: {target}")

detail_history = [h.asDict() for h in spark.sql(f"DESCRIBE HISTORY {detail}")
                  .filter(f"version > {detail_version_before}").orderBy("version").collect()]
detail_rows_after = spark.table(detail).count()
deleted = int(detail_history[0]["operationMetrics"].get("numDeletedRows", -1)) if detail_history else None
orphans_after = spark.sql(orphans_sql).first()[0]
post_sync_time = srow.get("Post-sync SQL Time (min)")

checks.update({
    "run_returned_true": status is True,
    "table_completed": srow.get("Sync Status") == "completed" and not srow.get("Error"),
    "post_sync_completed_line_logged": done_line is not None,
    "post_sync_no_commit_on_target_logged": no_commit_line is not None and no_commit_line > done_line,
    "no_post_sync_metrics_logged": "Post-sync SQL Metrics:" not in log_text,
    "summary_has_post_sync_time": post_sync_time is not None and post_sync_time == post_sync_time,   # not NaN
    "summary_has_no_post_sync_rows": "Post-sync SQL Rows" not in summary.columns or
                                     summary["Post-sync SQL Rows"].isna().all(),
    "post_sync_after_dedup_before_housekeeping": dedup_line is not None and housekeeping_line is not None and
                                                 completed_line is not None and
                                                 dedup_line < done_line < housekeeping_line < completed_line,
    "detail_one_new_delete_commit": [h["operation"] for h in detail_history] == ["DELETE"],
    "detail_deleted_rows_match_count_drop": deleted is not None and deleted == detail_rows_before - detail_rows_after,
    "detail_no_rows_without_header_after": orphans_after == 0,
})
details.update({
    "log": log_path,
    "status": status,
    "summary": {k: srow.get(k) for k in ("Sync Status", "Load Type", "Records Read", "Records Inserted",
                                         "Deduplicated Rows", "Post-sync SQL Time (min)", "Post-sync SQL Rows", "Error")},
    "post_sync_log_lines": [lines[i] for i in (done_line, no_commit_line) if i is not None],
    "after": {"detail_rows": detail_rows_after, "detail_deleted_rows": deleted, "target_rows": spark.table(target).count(),
              "detail_rows_without_header": orphans_after,
              "detail_history": [(h["version"], h["operation"], h["timestamp"]) for h in detail_history]},
    "restore_detail_with": f"RESTORE TABLE {detail} TO VERSION AS OF {detail_version_before}",
    "errors": [l for l in lines if "Level: ERROR" in l][:5],
})

result = {"passed": all(checks.values()), "checks": checks, "details": details}
print(json.dumps(result, indent=2, default=str))
if not result["passed"]:
    raise AssertionError(json.dumps(result, default=str))
dbutils.notebook.exit(json.dumps(result, default=str))

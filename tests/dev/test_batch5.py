# Databricks notebook source
# Integration tests for fix-plan batch 5, items 5.1 to 5.8.
#
# Part A (5.1, 5.4, 5.5): runs sync_sap_data_to_raw for category MISC with the tj30 config row patched in memory
#     (no config row is changed): timestamp_expression = "", timestamp_query = "  ", batch_size = NULL,
#     load_type = "merge-full". tj30t is unchanged. Checks: the run returns True; tj30 is loaded as wipeNload
#     (empty strings are not incremental, 5.1) and no timestamps row is written for it; the read used the default
#     batch size 1,000,000 (5.4); the unsupported load_type is logged as a warning (5.5); tj30 holds as many rows
#     as were inserted. Loads data into tj30 and tj30t (wipeNload, about 1,600 rows), as the MISC runs do.
# Part B (5.6, 5.8): scratch tables zz_dif_postsync_test and zz_dif_postsync_other (created and dropped).
#     run_post_sync_sql is called with UPDATE, DELETE, MERGE and INSERT statements on the target, and with an
#     UPDATE on another table. Checks: the logged metrics name the operation and the matching row count from the
#     real Delta operation metrics; an earlier commit is never reported; SQL on another table logs "no ... commit".
#     The log is parsed with parse_sync_log: "Post-sync SQL Rows" and "Post-sync SQL Time (min)" are formatted.
# Part C (5.7): scratch table zz_dif_comment_test (created and dropped). add_additional_columns adds a column
#     without a comment and one with quotes in its comment. Checks: the first has no comment (not "None"), the
#     second keeps its text.
# Requires the HANA JDBC driver (ngdbc.jar) on the cluster (part A).

import glob, json, logging, os, re, sys

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
deploy_root = "/Workspace" + os.path.dirname(os.path.dirname(notebook_path))
if deploy_root not in sys.path:
    sys.path.insert(0, deploy_root)

dbutils.widgets.text("catalog_name", "bi_test.db_jobctl")
dbutils.widgets.text("source_type", "saphana")
dbutils.widgets.text("source_system", "s4p")
dbutils.widgets.text("patched_table", "tj30")

# COMMAND ----------

import sap_databricks_sync_sdk.src.dataIngestionFramework as dif
from pyspark.sql import Row

catalog_name = dbutils.widgets.get("catalog_name")
source_type = dbutils.widgets.get("source_type")
source_system = dbutils.widgets.get("source_system")
patched_table = dbutils.widgets.get("patched_table")
checks, details = {}, {}

# ---------------------------------------------------------------- Part A: 5.1, 5.4, 5.5 in a real MISC sync
category = "MISC"
real_source_system_init = dif.source_system_init
config_rows = real_source_system_init(spark, catalog_name, source_type, source_system, category, "IntraDaily")
patched_rows = [r for r in config_rows if r.target_table == patched_table]
assert len(patched_rows) == 1, f"expected one {category} config row for {patched_table}"
pr = patched_rows[0]
patched_name = f"{pr.target_catalog}.{pr.target_schema}.{pr.target_table}"
ts_table = f"{pr.dif_timestamps_catalog_schema}.{pr.source_type}_{pr.source_system}_timestamps"
ts_where = f"target_catalog = '{pr.target_catalog}' AND target_schema = '{pr.target_schema}' AND target_table = '{pr.target_table}'"
ts_rows_before = spark.sql(f"SELECT count(*) FROM {ts_table} WHERE {ts_where}").first()[0]
patch = {"timestamp_expression": "", "timestamp_query": "  ", "batch_size": None, "load_type": "merge-full"}

def patched_init(*args, **kwargs):
    return [Row(**{**r.asDict(), **patch}) if r.target_table == patched_table else r
            for r in real_source_system_init(*args, **kwargs)]

log_dir = f"/dbfs/tmp/{source_type}_{source_system}"
prefix = f"{source_system}_to_databricks_{category}_IntraDaily"
dif.source_system_init = patched_init
try:
    status = dif.sync_sap_data_to_raw(spark, catalog_name, source_type, source_system, category, "IntraDaily")
finally:
    dif.source_system_init = real_source_system_init
log_path = sorted(glob.glob(f"{log_dir}/{prefix}_*.log"), key=os.path.getmtime)[-1]
log_text = open(log_path, encoding="utf-8").read()
summary = dif.parse_sync_log(log_path, format_output=False)
srow = summary[summary["Target Table"] == patched_name].to_dict("records")
srow = srow[0] if srow else {}
inserted = srow.get("Records Inserted")
ts_rows_after = spark.sql(f"SELECT count(*) FROM {ts_table} WHERE {ts_where}").first()[0]
table_rows = spark.table(patched_name).count()
checks.update({
    "A_run_returned_true": status is True,
    "A_patched_table_completed": srow.get("Sync Status") == "completed",
    "A_5_1_empty_strings_load_as_wipenload": srow.get("Load Type") == "wipeNload",
    "A_5_1_no_timestamps_row_written": ts_rows_after == ts_rows_before,
    "A_5_4_default_batch_size_logged": f"batch_size is 'None' for {patched_table}; using 1000000" in log_text,
    "A_5_4_read_used_default_batch_size": "Batch Size: 1000000" in log_text,
    "A_5_5_unsupported_load_type_warned": f"load_type 'merge-full' for {patched_name} is not supported and is ignored" in log_text,
    "A_rows_loaded": isinstance(inserted, (int, float)) and inserted > 0 and table_rows == inserted,
    "A_other_tables_completed": all(s == "completed" for s in summary["Sync Status"]),
})
details["A"] = {"log": log_path, "status": status, "patched": patched_name, "load_type": srow.get("Load Type"),
                "records_inserted": inserted, "table_rows": table_rows, "timestamps_rows": [ts_rows_before, ts_rows_after],
                "tables": summary[["Target Table", "Sync Status", "Load Type", "Records Inserted"]].to_dict("records"),
                "warnings": [l for l in log_text.splitlines() if "Level: WARNING" in l][:5]}

# ---------------------------------------------------------------- Part B: 5.6, 5.8 post-sync SQL metrics
schema = catalog_name                      # catalog.schema
tgt, other = f"{schema}.zz_dif_postsync_test", f"{schema}.zz_dif_postsync_other"
tcat, tsch = schema.split(".")
log_b = f"/tmp/dif_batch5_postsync.log"
if os.path.exists(log_b):
    os.remove(log_b)
lg = logging.getLogger("dif_batch5_postsync")
lg.setLevel(logging.INFO)
lg.propagate = False
fh = logging.FileHandler(log_b)
fh.setFormatter(logging.Formatter('Datetime: %(asctime)s | Level: %(levelname)s | Function: %(funcName)s | Line#: %(lineno)d | Message: %(message)s'))
lg.handlers = [fh]

def metrics_after(text_before_len):
    with open(log_b, encoding="utf-8") as f:
        return dif.extract_json_after(f.read()[text_before_len:], "Post-sync SQL Metrics:")

def log_len():
    fh.flush()
    return os.path.getsize(log_b)

cases = [
    ("UPDATE", f"UPDATE {tgt} SET v = v + 1 WHERE id <= 30", "UPDATE", 30),
    ("DELETE", f"DELETE FROM {tgt} WHERE id > 90", "DELETE", 9),      # 91-99; 100 was deleted before
    # 85-90 exist (updated: 6), 91-94 were deleted above (inserted: 4)
    ("MERGE", f"MERGE INTO {tgt} t USING (SELECT id, 0 AS v FROM range(85, 95)) s ON t.id = s.id "
              f"WHEN MATCHED THEN UPDATE SET t.v = s.v WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)", "MERGE", 10),
    ("INSERT", f"INSERT INTO {tgt} SELECT id, 1 AS v FROM range(200, 207)", "WRITE", 7),
]
try:
    spark.sql(f"DROP TABLE IF EXISTS {tgt}")
    spark.sql(f"DROP TABLE IF EXISTS {other}")
    spark.sql(f"CREATE TABLE {tgt} (id BIGINT, v BIGINT) TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")
    spark.sql(f"INSERT INTO {tgt} SELECT id, 0 FROM range(1, 101)")
    spark.sql(f"CREATE TABLE {other} (id BIGINT, v BIGINT)")
    spark.sql(f"INSERT INTO {other} SELECT id, 0 FROM range(1, 11)")
    spark.sql(f"DELETE FROM {tgt} WHERE id = 100")            # an earlier DELETE that must not be reported later
    lg.info(f"Sync started for table: {tgt}")
    results = {}
    for label, sql, op, rows in cases:
        start = log_len()
        ok = dif.run_post_sync_sql(spark, Row(target_catalog=tcat, target_schema=tsch, target_table="zz_dif_postsync_test",
                                              post_sync_sql=sql), lg)
        m = metrics_after(start) or {}
        results[label] = {"ok": ok, "operation": m.get("operation"), "rows": m.get("rows")}
        checks[f"B_5_6_{label}_operation_and_rows"] = ok is True and m.get("operation") == op and m.get("rows") == rows
    # SQL on another table: the target's latest commit (the INSERT above) must not be reported
    start = log_len()
    ok = dif.run_post_sync_sql(spark, Row(target_catalog=tcat, target_schema=tsch, target_table="zz_dif_postsync_test",
                                          post_sync_sql=f"UPDATE {other} SET v = 1"), lg)
    with open(log_b, encoding="utf-8") as f:
        tail = f.read()[start:]
    checks["B_5_6_other_table_no_metrics"] = ok is True and "Post-sync SQL Metrics:" not in tail and \
        "no WRITE/UPDATE/DELETE/MERGE commit on the target table" in tail
    results["other_table"] = {"ok": ok, "log": tail.strip().splitlines()[-1:] if tail.strip() else []}
    lg.info(f"Sync completed for table: {tgt}")
    fh.flush()
    parsed = dif.parse_sync_log(log_b, format_output=True)
    prow = parsed.to_dict("records")[0] if len(parsed) else {}
    checks["B_5_8_post_sync_time_formatted"] = bool(re.fullmatch(r"\d+\.\d{2}", str(prow.get("Post-sync SQL Time (min)", ""))))
    # the parser reads the first post-sync metrics in a segment (one post_sync_sql per table in a real sync): UPDATE
    checks["B_5_8_post_sync_rows_formatted"] = str(prow.get("Post-sync SQL Rows")) == "30" and \
        prow.get("Post-sync SQL Operation") == "UPDATE"
    results["parsed"] = {k: prow.get(k) for k in ("Target Table", "Post-sync SQL Operation", "Post-sync SQL Rows", "Post-sync SQL Time (min)")}
    details["B"] = results
finally:
    fh.close()
    spark.sql(f"DROP TABLE IF EXISTS {tgt}")
    spark.sql(f"DROP TABLE IF EXISTS {other}")
checks["B_scratch_tables_dropped"] = not spark.catalog.tableExists(tgt) and not spark.catalog.tableExists(other)

# ---------------------------------------------------------------- Part C: 5.7 column comment
ctab = f"{schema}.zz_dif_comment_test"
spec = [{"tgt_column": "c_no_comment", "tgt_column_type": "string"},
        {"tgt_column": "c_comment", "tgt_column_type": "string", "tgt_column_comment": 'say "hi" it\'s'}]
try:
    spark.sql(f"DROP TABLE IF EXISTS {ctab}")
    spark.sql(f"CREATE TABLE {ctab} (id INT)")
    ok = dif.add_additional_columns(spark, Row(target_catalog=tcat, target_schema=tsch, target_table="zz_dif_comment_test",
                                               computed_column=json.dumps(spec), audit_columns=None),
                                    "computed columns", None)
    comments = {f.name: f.metadata.get("comment") for f in spark.table(ctab).schema.fields}
    checks["C_5_7_columns_added"] = ok is True and "c_no_comment" in comments and "c_comment" in comments
    checks["C_5_7_no_comment_when_missing"] = comments.get("c_no_comment") is None
    checks["C_5_7_comment_text_kept"] = comments.get("c_comment") == 'say "hi" it\'s'
    details["C"] = comments
finally:
    spark.sql(f"DROP TABLE IF EXISTS {ctab}")
checks["C_scratch_table_dropped"] = not spark.catalog.tableExists(ctab)

result = {"passed": all(checks.values()), "checks": checks, "details": details}
print(json.dumps(result, indent=2, default=str))
if not result["passed"]:
    raise AssertionError(json.dumps(result, default=str))
dbutils.notebook.exit(json.dumps(result, default=str))

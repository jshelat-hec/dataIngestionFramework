# Databricks notebook source
# Integration tests for fix-plan items 5.9, 5.10, 5.13 and integration test I1 (wipeNload table created from scratch).
#
# Part A (5.9, U5 on real Spark): a column map DataFrame built in memory (the shape build_column_map returns).
#     Checks the column helpers still in use and build_column_clause against expected strings, and that the removed
#     helpers are gone. No tables are read or written.
# Part B (5.10): source_system_init binds the run parameters as named parameters. Checks: MISC and the pattern MIS%
#     return the MISC rows; an invalid category returns no rows and prints the error; sync_sap_data_to_raw with an
#     invalid category returns False before any table is synced. No tables are written.
# Part C (5.13): sync_sap_data_to_raw for MISC with the tj30 config row duplicated in memory (no config row is
#     changed). Checks: the run returns False, logs the duplicate, starts no table, and tj30 and tj30t get no commit.
# Part D (I1): the fagl_011zc config row (wipeNload, computed column VONKT_BISKT, cluster key VONKT_BISKT) is patched
#     in memory to load a new scratch table zz_dif_i1_fagl_011zc (no config row is changed). Run 1 creates the
#     table from scratch and loads it; run 2 reloads it. Checks: creation path (columns, comments, tags, computed
#     and audit columns, defaults, primary key, clustering, table properties), rows equal the source count, no
#     timestamps row, reload is TRUNCATE + WRITE, OPTIMIZE FULL only in the run that set the cluster keys. The
#     scratch table is compared with the existing bi_test.db_jobctl.fagl_011zc and dropped at the end.
# Requires the HANA JDBC driver (ngdbc.jar) on the cluster (parts C and D).

import contextlib, glob, io, json, os, sys

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
deploy_root = "/Workspace" + os.path.dirname(os.path.dirname(notebook_path))
if deploy_root not in sys.path:
    sys.path.insert(0, deploy_root)

dbutils.widgets.text("catalog_name", "bi_test.db_jobctl")
dbutils.widgets.text("source_type", "saphana")
dbutils.widgets.text("source_system", "s4p")
dbutils.widgets.text("i1_source_table", "fagl_011zc")

# COMMAND ----------

import sap_databricks_sync_sdk.src.dataIngestionFramework as dif
from pyspark.sql import Row, functions as F

catalog_name = dbutils.widgets.get("catalog_name")
source_type = dbutils.widgets.get("source_type")
source_system = dbutils.widgets.get("source_system")
i1_source_table = dbutils.widgets.get("i1_source_table")
frequency = "IntraDaily"
checks, details = {}, {}
log_dir = f"/dbfs/tmp/{source_type}_{source_system}"


def latest_log(category):
    paths = sorted(glob.glob(f"{log_dir}/{source_system}_to_databricks_{category}_{frequency}_*.log"), key=os.path.getmtime)
    return paths[-1] if paths else None


def last_version(name):
    return spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").first()["version"]


def history_since(name, version):
    return [h.asDict() for h in spark.sql(f"DESCRIBE HISTORY {name}").filter(f"version > {version}").orderBy("version").collect()]


# ---------------------------------------------------------------- Part A: 5.9 and U5 on real Spark
def map_row(src=None, src_pos=None, src_pk_pos=None, tgt=None, tgt_pos=None, tgt_pk_pos=None, dml=None, expr=None):
    return (src, src_pos, src if src_pk_pos else None, src_pk_pos, tgt, tgt_pos, tgt if tgt_pk_pos else None,
            tgt_pk_pos, dml, expr)


column_map = spark.createDataFrame([
    map_row("/PRA/DOC_NO", 3, 2, "/PRA/DOC_NO", 3, 2),
    map_row("MANDT", 1, 1, "MANDT", 1, 1),
    map_row("BUKRS", 2, None, "BUKRS", 2, None),
    map_row("NEW_IN_SOURCE", 4, None, None, None, None),
    map_row("GJAHR", 5, 3, None, None, None),
    map_row("RCLNT_RLDNR", 7, None, "RCLNT_RLDNR", 7, None, expr="(src.RCLNT||src.RLDNR)"),
    map_row("ZDB_LC_TIMESTAMP", 6, None, "ZDB_LC_TIMESTAMP", 6, None, expr="cast(src.TIMESTAMP/1000000 as int)"),
    map_row(None, None, None, "zdtim_updated_utc", 9, None, dml="insert,update"),
    map_row(None, None, None, "zdtim_created_utc", 8, None, dml="insert"),
], "src_column_name string, src_column_position int, src_pk_column_name string, src_pk_column_position int, "
   "tgt_column_name string, tgt_column_position int, tgt_pk_column_name string, tgt_pk_column_position int, "
   "dml_action string, src_column_expression string")

col = F.col
a_results = {
    "src_columns": dif.get_src_columns_as_list(column_map, "src"),
    "src_pkey_columns": dif.get_src_pkey_columns_as_list(column_map, "src", "asc", '"', "No"),
    "src_additional_columns": dif.get_src_additional_columns_as_list(column_map, "", "asc", '', "Yes"),
    "tgt_pkey_names": dif.get_tgt_pkey_column_names(column_map),
    "insert_ts_column": dif.get_insert_timestamp_column(column_map),
    "join_clause": dif.build_column_clause(column_map, "tgt_column_name", "src_column_name",
                                           col("src_column_name").isNotNull() & col("tgt_column_name").isNotNull()
                                           & col("dml_action").isNull() & col("src_column_expression").isNull(),
                                           "tgt_column_position", "asc", "tgt", "src", "`", "No"),
    "audit_target_list": dif.build_column_clause(column_map, None, "tgt_column_name", col("dml_action").isNotNull(),
                                                 "tgt_column_position", "asc", "", "tgt", "`", "No"),
    "pk_desc_unquoted": dif.build_column_clause(column_map, "src_column_name", None, col("src_pk_column_name").isNotNull(),
                                                "src_pk_column_position", "desc", "", "", ""),
    "empty_after_filter": dif.build_column_clause(column_map, "tgt_column_name", None,
                                                  col("dml_action").rlike(r"\bdelete\b"), "tgt_column_position"),
}
a_expected = {
    "src_columns": 'src."MANDT", src."BUKRS", src."/PRA/DOC_NO"',
    "src_pkey_columns": 'src."MANDT", src."/PRA/DOC_NO"',
    "src_additional_columns": "cast(src.TIMESTAMP/1000000 as int) as ZDB_LC_TIMESTAMP, (src.RCLNT||src.RLDNR) as RCLNT_RLDNR",
    "tgt_pkey_names": ["MANDT", "/PRA/DOC_NO"],
    "insert_ts_column": "`zdtim_created_utc`",
    "join_clause": "tgt.`MANDT` = src.`MANDT` and tgt.`BUKRS` = src.`BUKRS` and tgt.`/PRA/DOC_NO` = src.`/PRA/DOC_NO`",
    "audit_target_list": "tgt.`zdtim_created_utc`, tgt.`zdtim_updated_utc`",
    "pk_desc_unquoted": "GJAHR, /PRA/DOC_NO, MANDT",
    "empty_after_filter": "",
}
for key, expected in a_expected.items():
    checks[f"A_u5_{key}"] = a_results[key] == expected
removed = ["get_src_nonkey_columns_as_list", "get_tgt_columns_as_list", "get_tgt_nonkey_columns_as_list",
           "get_tgt_additional_columns_as_list", "get_all_columns_as_join", "get_nonkey_columns_as_join",
           "get_additional_columns_as_join", "bld_upd_expr_for_audit_columns", "download_logfile_from_s3",
           "get_tgt_pkey_columns_as_list", "get_audit_columns_as_list", "get_cluster_columns_as_list",
           "get_pkey_columns_as_join", "get_audit_columns_as_join"]
checks["A_5_9_removed_helpers_absent"] = not [n for n in removed if hasattr(dif, n)]
details["A"] = {k: v for k, v in a_results.items() if a_results[k] != a_expected[k]}

# ---------------------------------------------------------------- Part B: 5.10 run parameters
misc_rows = dif.source_system_init(spark, catalog_name, source_type, source_system, "MISC", frequency)
pattern_rows = dif.source_system_init(spark, catalog_name, source_type, source_system, "MIS%", frequency)
all_rows = dif.source_system_init(spark, catalog_name, source_type, source_system, "%", "%")
buf = io.StringIO()
with contextlib.redirect_stdout(buf):
    bad_rows = dif.source_system_init(spark, catalog_name, source_type, source_system, "MISC' OR '1'='1", frequency)
bad_init_out = buf.getvalue()
buf = io.StringIO()
with contextlib.redirect_stdout(buf):
    bad_status = dif.sync_sap_data_to_raw(spark, catalog_name, source_type, source_system, "MISC'; --", frequency)
bad_sync_out = buf.getvalue()
checks.update({
    "B_5_10_misc_rows": sorted(r.target_table for r in misc_rows) == ["tj30", "tj30t"],
    "B_5_10_like_pattern_bound": sorted(r.target_table for r in pattern_rows) == ["tj30", "tj30t"],
    "B_5_10_wildcard_returns_all_active_rows": len(all_rows) == spark.sql(
        f"SELECT count(*) FROM {catalog_name}.{source_type}_source_table WHERE source_system = '{source_system}' "
        f"AND suspend_sync = false").first()[0],
    "B_5_10_invalid_category_no_rows": bad_rows == [] and "Invalid run parameter(s): data_sync_category" in bad_init_out,
    "B_5_10_invalid_category_fails_run": bad_status is False and "No tables were synced." in bad_sync_out
                                         and "Sync started for table" not in bad_sync_out,
})
details["B"] = {"misc": [r.target_table for r in misc_rows], "all_rows": len(all_rows),
                "bad_init_out": bad_init_out.strip(), "bad_sync_out": bad_sync_out.strip()[:400]}

# ---------------------------------------------------------------- Part C: 5.13 duplicate config rows
real_source_system_init = dif.source_system_init
misc_names = [f"{r.target_catalog}.{r.target_schema}.{r.target_table}" for r in misc_rows]
versions_before = {n: last_version(n) for n in misc_names}


def duplicated_init(*args, **kwargs):
    rows = real_source_system_init(*args, **kwargs)
    return rows + [r for r in rows if r.target_table == "tj30"]


dif.source_system_init = duplicated_init
try:
    dup_status = dif.sync_sap_data_to_raw(spark, catalog_name, source_type, source_system, "MISC", frequency)
finally:
    dif.source_system_init = real_source_system_init
dup_log = latest_log("MISC")
dup_text = open(dup_log, encoding="utf-8").read() if dup_log else ""
tj30_name = [n for n in misc_names if n.endswith(".tj30")][0]
checks.update({
    "C_5_13_run_returned_false": dup_status is False,
    "C_5_13_duplicate_logged": f"Duplicate config rows: more than one row in {catalog_name}.{source_type}_source_table "
                               f"loads {tj30_name} (2 rows)" in dup_text,
    "C_5_13_no_table_started": "Sync started for table" not in dup_text,
    "C_5_13_no_commit_on_misc_tables": all(last_version(n) == v for n, v in versions_before.items()),
})
details["C"] = {"log": dup_log, "errors": [l for l in dup_text.splitlines() if "Level: ERROR" in l][:3]}

# ---------------------------------------------------------------- Part D: I1 wipeNload table created from scratch
acct_rows = real_source_system_init(spark, catalog_name, source_type, source_system, "%", frequency)
src_row = [r for r in acct_rows if r.target_table == i1_source_table]
assert len(src_row) == 1, f"expected one config row for {i1_source_table}"
src_row = src_row[0]
category = src_row.data_sync_category
scratch_table = f"zz_dif_i1_{i1_source_table}"
existing = f"{src_row.target_catalog}.{src_row.target_schema}.{src_row.target_table}"
scratch = f"{src_row.target_catalog}.{src_row.target_schema}.{scratch_table}"
patched_row = Row(**{**src_row.asDict(), "target_table": scratch_table})
ts_table = f"{src_row.dif_timestamps_catalog_schema}.{src_row.source_type}_{src_row.source_system}_timestamps"
ts_where = (f"target_catalog = '{src_row.target_catalog}' AND target_schema = '{src_row.target_schema}' "
            f"AND target_table = '{scratch_table}'")
assert not dif.is_incremental(src_row), f"{i1_source_table} must be a wipeNload table"


def scratch_init(*args, **kwargs):
    return [patched_row]


def columns_info(full_name):
    cat, sch, tab = full_name.split(".")
    return {r["column_name"]: r.asDict() for r in spark.sql(
        f"SELECT column_name, full_data_type, is_nullable, column_default, comment FROM {cat}.information_schema.columns "
        f"WHERE table_schema = '{sch}' AND table_name = '{tab}'").collect()}


def column_tags(full_name):
    cat, sch, tab = full_name.split(".")
    return sorted((r[0], r[1], r[2]) for r in spark.sql(
        f"SELECT column_name, tag_name, tag_value FROM {cat}.information_schema.column_tags "
        f"WHERE schema_name = '{sch}' AND table_name = '{tab}'").collect())


def primary_key(full_name):
    cat, sch, tab = full_name.split(".")
    return [r[0] for r in spark.sql(
        f"SELECT k.column_name FROM {cat}.information_schema.table_constraints c "
        f"JOIN {cat}.information_schema.key_column_usage k ON c.constraint_catalog = k.constraint_catalog "
        f"AND c.constraint_schema = k.constraint_schema AND c.constraint_name = k.constraint_name "
        f"WHERE c.table_schema = '{sch}' AND c.table_name = '{tab}' AND c.constraint_type = 'PRIMARY KEY' "
        f"ORDER BY k.ordinal_position").collect()]


def run_scratch_sync():
    dif.source_system_init = scratch_init
    try:
        status = dif.sync_sap_data_to_raw(spark, catalog_name, source_type, source_system, category, frequency)
    finally:
        dif.source_system_init = real_source_system_init
    path = latest_log(category)
    text = open(path, encoding="utf-8").read()
    summary = dif.parse_sync_log(path, format_output=False)
    srow = summary[summary["Target Table"] == scratch].to_dict("records")
    return status, text, (srow[0] if srow else {})


try:
    spark.sql(f"DROP TABLE IF EXISTS {scratch}")
    checks["D_scratch_absent_before_run"] = not spark.catalog.tableExists(scratch)

    # Run 1: create from scratch and load
    status1, log1, sum1 = run_scratch_sync()
    hist1 = [h["operation"] for h in spark.sql(f"DESCRIBE HISTORY {scratch}").orderBy("version").collect()]
    detail = spark.sql(f"DESCRIBE DETAIL {scratch}").first().asDict()
    existing_detail = spark.sql(f"DESCRIBE DETAIL {existing}").first().asDict()
    # DESCRIBE DETAIL.properties leaves out the delta.feature.* entries; SHOW TBLPROPERTIES lists them
    props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {scratch}").collect()}
    # information_schema.columns.column_default is empty for these columns; Delta keeps the default in the
    # column metadata (CURRENT_DEFAULT), which SHOW CREATE TABLE also prints
    defaults = {f.name: f.metadata.get("CURRENT_DEFAULT") for f in spark.table(scratch).schema.fields}
    cols_new, cols_old = columns_info(scratch), columns_info(existing)
    computed = json.loads(src_row.computed_column)[0]["tgt_column"]
    audit = [a["tgt_column"] for a in json.loads(src_row.audit_columns)]
    rows1 = spark.table(scratch).count()
    computed_mismatch = spark.sql(
        f"SELECT count(*) FROM {scratch} WHERE `{computed}` IS NULL OR `{computed}` <> concat(VONKT, BISKT)").first()[0]
    audit_nulls = spark.sql(f"SELECT count(*) FROM {scratch} WHERE " +
                            " OR ".join(f"`{c}` IS NULL" for c in audit)).first()[0]
    tags_new, tags_old = column_tags(scratch), column_tags(existing)
    pk_new, pk_old = primary_key(scratch), primary_key(existing)
    source_cols = [c for c in cols_new if c not in audit]
    diff_vs_existing = {
        "scratch_minus_existing": spark.table(scratch).select(*[f"`{c}`" for c in source_cols]).exceptAll(
            spark.table(existing).select(*[f"`{c}`" for c in source_cols])).count(),
        "existing_minus_scratch": spark.table(existing).select(*[f"`{c}`" for c in source_cols]).exceptAll(
            spark.table(scratch).select(*[f"`{c}`" for c in source_cols])).count(),
    }
    ts_rows = spark.sql(f"SELECT count(*) FROM {ts_table} WHERE {ts_where}").first()[0]
    optimize1 = [h for h in history_since(scratch, -1) if h["operation"] == "OPTIMIZE"]
    checks.update({
        "D_run1_returned_true": status1 is True,
        "D_run1_completed_as_wipenload": sum1.get("Sync Status") == "completed" and sum1.get("Load Type") == "wipeNload",
        "D_run1_table_created_by_sync": bool(hist1) and hist1[0] == "CREATE TABLE",
        "D_columns_match_existing_table": {c: (v["full_data_type"], v["is_nullable"]) for c, v in cols_new.items()} ==
                                          {c: (v["full_data_type"], v["is_nullable"]) for c, v in cols_old.items()},
        "D_source_column_comments_present": any((cols_new[c]["comment"] or "").strip() for c in source_cols if c != computed),
        "D_no_comment_text_None": all((v["comment"] or "") != "None" for v in cols_new.values()),
        "D_table_comment_set": bool((detail.get("description") or "").strip()) and
                               detail.get("description") == existing_detail.get("description"),
        "D_column_tags_match_existing_table": bool(tags_new) and tags_new == tags_old,
        "D_computed_column_not_null_and_correct": cols_new.get(computed, {}).get("is_nullable") == "NO" and computed_mismatch == 0,
        "D_computed_column_comment": cols_new.get(computed, {}).get("comment") == json.loads(src_row.computed_column)[0]["tgt_column_comment"],
        "D_audit_columns_not_null_with_default": all(cols_new.get(c, {}).get("is_nullable") == "NO" and
                                                     (defaults.get(c) or "").lower() == "current_timestamp()"
                                                     for c in audit) and audit_nulls == 0,
        "D_primary_key_matches_existing_table": bool(pk_new) and pk_new == pk_old,
        "D_clustering_is_config_key": list(detail.get("clusteringColumns") or []) == [src_row.liquid_cluster_expression.strip()],
        "D_table_properties": props.get("delta.columnMapping.mode") == "name" and
                              props.get("delta.enableDeletionVectors") == "true" and
                              props.get("delta.feature.allowColumnDefaults") == "supported",
        "D_rows_equal_source_count": rows1 > 0 and rows1 == sum1.get("Records Inserted") == sum1.get("Source Table Record Count"),
        "D_no_timestamps_row": ts_rows == 0,
        "D_run1_optimize_full_after_cluster_keys_set": f"Cluster keys of {scratch} changed in this sync: running OPTIMIZE FULL" in log1
                                                      and any(json.loads(h["operationParameters"].get("isFull", "false")) is True
                                                              for h in optimize1),
    })
    v1 = last_version(scratch)

    # Run 2: reload
    status2, log2, sum2 = run_scratch_sync()
    hist2 = history_since(scratch, v1)
    ops2 = [h["operation"] for h in hist2]
    rows2 = spark.table(scratch).count()
    optimize2 = [h for h in hist2 if h["operation"] == "OPTIMIZE"]
    checks.update({
        "D_run2_returned_true": status2 is True and sum2.get("Sync Status") == "completed",
        "D_run2_truncate_then_write": "TRUNCATE" in ops2 and "WRITE" in ops2 and ops2.index("TRUNCATE") < ops2.index("WRITE")
                                      and "CREATE TABLE" not in ops2,
        "D_run2_rows_replaced": rows2 == sum2.get("Records Inserted") == sum2.get("Source Table Record Count"),
        "D_run2_no_cluster_change_or_full_optimize": "CLUSTER BY" not in ops2 and "running OPTIMIZE FULL" not in log2
                                                     and bool(optimize2) and all(
            json.loads(h["operationParameters"].get("isFull", "false")) is False for h in optimize2),
    })
    details["D"] = {"scratch": scratch, "existing": existing, "history_run1": hist1, "history_run2": ops2,
                    "audit_defaults": {c: defaults.get(c) for c in audit},
                    "properties": {k: props.get(k) for k in ("delta.columnMapping.mode", "delta.enableDeletionVectors",
                                                             "delta.feature.allowColumnDefaults")},
                    "rows": [rows1, rows2], "summary_run1": {k: sum1.get(k) for k in ("Sync Status", "Load Type", "Records Inserted", "Source Table Record Count", "Error")},
                    "columns": len(cols_new), "tags": len(tags_new), "primary_key": pk_new,
                    "clustering": detail.get("clusteringColumns"), "diff_vs_existing_table": diff_vs_existing,
                    "column_differences": {c: [cols_new.get(c), cols_old.get(c)] for c in set(cols_new) | set(cols_old)
                                           if (cols_new.get(c) or {}).get("full_data_type") != (cols_old.get(c) or {}).get("full_data_type")
                                           or (cols_new.get(c) or {}).get("is_nullable") != (cols_old.get(c) or {}).get("is_nullable")},
                    "errors": [l for l in (log1 + log2).splitlines() if "Level: ERROR" in l][:5]}
finally:
    dif.source_system_init = real_source_system_init
    spark.sql(f"DROP TABLE IF EXISTS {scratch}")
    if spark.sql(f"SELECT count(*) FROM {ts_table} WHERE {ts_where}").first()[0]:     # none expected for wipeNload
        spark.sql(f"DELETE FROM {ts_table} WHERE {ts_where}")
checks["D_scratch_table_dropped"] = not spark.catalog.tableExists(scratch)

result = {"passed": all(checks.values()), "checks": checks, "details": details}
print(json.dumps(result, indent=2, default=str))
if not result["passed"]:
    raise AssertionError(json.dumps(result, default=str))
dbutils.notebook.exit(json.dumps(result, default=str))

# Databricks notebook source
# Dev test for version 4 item 4.6 (plan L15): dedup_scope 'incremental'.
#
# Part A (no HANA): scratch table bi_test.db_jobctl.zz_dif_dedup_scope_test (created and dropped) with a RELY primary
#     key, as the framework creates them. dedup_target_table with a cutoff removes the older copies of keys that
#     have a row inserted after the cutoff (including copies before it), keeps ties, and leaves a key with only old
#     copies alone; a whole-table call then removes that one too. Confirms the EXISTS filter is not rewritten by the
#     RELY key on Databricks (GROUP BY was, fix plan 2.6).
# Part B: sync_sap_data_to_raw for category PRA limited in memory to `table` (default pra_acct_doc, whose config row
#     has dedup_scope = 'incremental'). Checks: run returned True; the table record has dedup_scope 'incremental' and
#     dedup_since_utc = start of the latest completed sync before this run minus 60 minutes; the log says so; the
#     table completed; no key with a row inserted since the cutoff keeps an older copy. LOADS DATA into the table.
# Requires the HANA JDBC driver (ngdbc.jar) on the cluster (part B).

import json, os, sys
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
deploy_root = "/Workspace" + os.path.dirname(os.path.dirname(notebook_path))
if deploy_root not in sys.path:
    sys.path.insert(0, deploy_root)

dbutils.widgets.text("catalog_name", "bi_test.db_jobctl")
dbutils.widgets.text("source_type", "saphana")
dbutils.widgets.text("source_system", "s4p")
dbutils.widgets.text("data_sync_category", "PRA")
dbutils.widgets.text("table", "pra_acct_doc")

# COMMAND ----------

import sap_databricks_sync_sdk.src.dataIngestionFramework as dif

catalog_name = dbutils.widgets.get("catalog_name")
source_type = dbutils.widgets.get("source_type")
source_system = dbutils.widgets.get("source_system")
category = dbutils.widgets.get("data_sync_category")
target = dbutils.widgets.get("table").strip()
catalog, schema = catalog_name.split(".")
checks, details = {}, {}


def utc(literal):
    micros = spark.sql(f"SELECT unix_micros(TIMESTAMP'{literal}')").first()[0]
    return datetime.fromtimestamp(micros / 1_000_000, tz=timezone.utc)


# ---------------------------------------------------------------- Part A: scratch table with a RELY key
scratch = f"{catalog}.{schema}.zz_dif_dedup_scope_test"
spark.sql(f"DROP TABLE IF EXISTS {scratch}")
spark.sql(f"""CREATE TABLE {scratch} (`K1` STRING NOT NULL, `/X/K2` INT NOT NULL, val STRING,
              zdtim_created_utc TIMESTAMP, zdtim_updated_utc TIMESTAMP,
              CONSTRAINT zz_dif_dedup_scope_test_pk PRIMARY KEY (`K1`, `/X/K2`) RELY)
              TBLPROPERTIES ('delta.columnMapping.mode' = 'name', 'delta.enableDeletionVectors' = 'true')""")
rows = [("A", 1, "a-old", "2026-01-01 00:00:00"), ("A", 1, "a-new1", "2026-07-01 00:00:00"), ("A", 1, "a-new2", "2026-07-02 00:00:00"),
        ("B", 1, "b-old", "2026-01-01 00:00:00"), ("B", 1, "b-tie1", "2026-07-02 00:00:00"), ("B", 1, "b-tie2", "2026-07-02 00:00:00"),
        ("C", 1, "c-only", "2026-07-01 00:00:00"),
        ("D", 1, "d-old1", "2026-01-01 00:00:00"), ("D", 1, "d-old2", "2026-01-02 00:00:00"),
        ("D", 2, "d2-only", "2026-01-01 00:00:00")]
spark.sql(f"INSERT INTO {scratch} VALUES " +
          ", ".join(f"('{k}', {k2}, '{v}', TIMESTAMP'{ts}', TIMESTAMP'{ts}')" for k, k2, v, ts in rows))
cmap = spark.createDataFrame([
    ("K1", "K1", 1, "K1", 1, None), ("/X/K2", "/X/K2", 2, "/X/K2", 2, None), ("val", "val", 3, None, None, None),
    (None, "zdtim_created_utc", 4, None, None, "insert"), (None, "zdtim_updated_utc", 5, None, None, "insert,update"),
], "src_column_name string, tgt_column_name string, tgt_column_position int, tgt_pk_column_name string, "
   "tgt_pk_column_position int, dml_action string")
tbl = SimpleNamespace(target_catalog=catalog, target_schema=schema, target_table="zz_dif_dedup_scope_test")


def remaining():
    return sorted((r.K1, r["/X/K2"], r.val) for r in spark.table(scratch).collect())


group_by_dups = spark.sql(f"SELECT count(*) FROM (SELECT `K1`, `/X/K2` FROM {scratch} GROUP BY `K1`, `/X/K2` "
                          f"HAVING count(*) > 1)").first()[0]
rec = {"dedup_since_utc": utc("2026-06-01 00:00:00")}
ok = dif.dedup_target_table(spark, tbl, cmap, None, rec)
after_incremental = remaining()
checks["A_rely_key_hides_group_by"] = group_by_dups == 0            # as in fix plan 2.6: the RELY key is in effect
checks["A_incremental_ok"] = ok is True and (rec.get("dedup_rows_deleted"), rec.get("dedup_tied_keys")) == (3, 1)
checks["A_incremental_rows"] = after_incremental == sorted([
    ("A", 1, "a-new2"), ("B", 1, "b-tie1"), ("B", 1, "b-tie2"), ("C", 1, "c-only"),
    ("D", 1, "d-old1"), ("D", 1, "d-old2"), ("D", 2, "d2-only")])
whole = {}
ok = dif.dedup_target_table(spark, tbl, cmap, None, whole)
checks["A_whole_table_removes_the_rest"] = ok is True and whole.get("dedup_rows_deleted") == 1 and remaining() == sorted([
    ("A", 1, "a-new2"), ("B", 1, "b-tie1"), ("B", 1, "b-tie2"), ("C", 1, "c-only"), ("D", 1, "d-old2"), ("D", 2, "d2-only")])
details["A"] = {"incremental": rec, "after_incremental": after_incremental, "whole": whole}
spark.sql(f"DROP TABLE IF EXISTS {scratch}")
checks["A_scratch_dropped"] = not spark.catalog.tableExists(scratch)

# COMMAND ----------

# ---------------------------------------------------------------- Part B: real incremental sync
log_table = dif.get_dif_logs_table_name(spark, catalog_name, source_type, source_system)
real_init = dif.source_system_init
cfg = [r for r in real_init(spark, catalog_name, source_type, source_system, category, "%") if r.target_table == target]
assert len(cfg) == 1, f"expected one {category} config row for {target}"
cfg = cfg[0]
name = f"{cfg.target_catalog}.{cfg.target_schema}.{cfg.target_table}"
last_start = dif.get_last_dedup_start(spark, log_table, cfg.target_catalog, cfg.target_schema, cfg.target_table)
expected_since = last_start - timedelta(minutes=dif.DEDUP_INCREMENTAL_MARGIN_MINUTES) if last_start else None
checks["B_config_is_incremental"] = (cfg.dedup_scope or "").strip().lower() == "incremental"
checks["B_previous_completed_sync_found"] = last_start is not None

dif.source_system_init = lambda *a, **k: [r for r in real_init(*a, **k) if r.target_table == target]
try:
    status = dif.sync_sap_data_to_raw(spark, catalog_name, source_type, source_system, category, "%")
finally:
    dif.source_system_init = real_init

r = [x.asDict(recursive=True) for x in spark.sql(
    f"SELECT * FROM {log_table} WHERE record_type = 'table' AND target_catalog = :c AND target_schema = :s "
    f"AND target_table = :t ORDER BY logged_at_utc DESC LIMIT 1",
    args={"c": cfg.target_catalog, "s": cfg.target_schema, "t": cfg.target_table}).collect()][0]
since = r["dedup_since_utc"]
since_utc = since.replace(tzinfo=timezone.utc) if since is not None and since.tzinfo is None else since
texts = [m["message"] for m in r["log_messages"] or []]
checks.update({
    "B_run_returned_true": status is True,
    "B_table_completed": r["sync_status"] == "completed" and r["error"] is None,
    "B_scope_recorded": r["dedup_scope"] == "incremental",
    "B_since_is_last_start_minus_margin": since_utc is not None and expected_since is not None
                                          and abs((since_utc - expected_since).total_seconds()) < 1,
    "B_log_says_incremental": any("keys with a row inserted since" in t for t in texts),
})
if since_utc is not None:
    micros = int(since_utc.timestamp() * 1_000_000)
    pk = [x[0] for x in spark.sql(f"""
        SELECT kcu.column_name FROM {cfg.target_catalog}.information_schema.table_constraints tc
        JOIN {cfg.target_catalog}.information_schema.key_column_usage kcu
          ON tc.constraint_name = kcu.constraint_name AND tc.table_schema = kcu.table_schema AND tc.table_name = kcu.table_name
        WHERE tc.constraint_type = 'PRIMARY KEY' AND tc.table_schema = '{cfg.target_schema}' AND tc.table_name = '{cfg.target_table}'
        ORDER BY kcu.ordinal_position""").collect()]
    key_expr = "concat_ws(chr(0), " + ", ".join(f"cast(t.`{c}` AS string)" for c in pk) + ")"
    join = " AND ".join(f"t.`{c}` = n.`{c}`" for c in pk)
    # grouped by an expression of the key, which the RELY key does not rewrite (fix plan 2.6)
    older = spark.sql(f"""SELECT count(*) FROM (SELECT {key_expr} AS k FROM {name} t
        WHERE EXISTS (SELECT 1 FROM {name} n WHERE n.zdtim_created_utc >= timestamp_micros({micros}) AND {join})
        GROUP BY {key_expr} HAVING count(*) > 1 AND min(t.zdtim_created_utc) < max(t.zdtim_created_utc))""").first()[0]
    checks["B_no_older_copies_for_keys_since_cutoff"] = older == 0
    details["B_keys_with_older_copies"] = older
details["B"] = {k: r[k] for k in ("dedup_scope", "dedup_since_utc", "records_inserted", "dedup_rows_deleted",
                                  "dedup_tied_keys", "dedup_time_in_minutes", "sync_time_in_minutes", "batches",
                                  "table_time_in_minutes", "tgt_table_record_count", "optimize_time_in_minutes",
                                  "vacuum_time_in_minutes")}
details["B"]["last_completed_start"] = last_start

result = {"passed": all(checks.values()), "checks": checks, "details": details}
print(json.dumps(result, indent=2, default=str))
if not result["passed"]:
    raise AssertionError(json.dumps(result, default=str))
dbutils.notebook.exit(json.dumps(result, default=str))

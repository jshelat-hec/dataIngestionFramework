# Databricks notebook source
# Whole-table de-dup of one target table with the deployed version 4 code (owner request 2026-12-22, pra_acct_doc).
# Builds the column map as load_data_from_source_system does (source metadata from HANA, target columns, audit
# columns), then calls dedup_target_table without a cutoff, so every key of the table is checked (dedup_scope
# 'table'), whatever the config row says. No rows are loaded and no run log record is written. DELETES the older
# copies of duplicate keys in the table. Requires the HANA JDBC driver (ngdbc.jar) for the source metadata.

import json, logging, os, sys
from datetime import datetime, timezone

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
deploy_root = "/Workspace" + os.path.dirname(os.path.dirname(notebook_path))
if deploy_root not in sys.path:
    sys.path.insert(0, deploy_root)

dbutils.widgets.text("catalog_name", "bi_test.db_jobctl")
dbutils.widgets.text("source_type", "saphana")
dbutils.widgets.text("source_system", "s4p")
dbutils.widgets.text("table", "pra_acct_doc")

# COMMAND ----------

import sap_databricks_sync_sdk.src.dataIngestionFramework as dif

catalog_name = dbutils.widgets.get("catalog_name")
source_type = dbutils.widgets.get("source_type")
source_system = dbutils.widgets.get("source_system")
target = dbutils.widgets.get("table").strip()

lg, buffer = dif.setup_logging("INFO", f"dif.full_dedup.{target}")
rows = [r for r in dif.source_system_init(spark, catalog_name, source_type, source_system, "%", "%")
        if r.target_table == target]
assert len(rows) == 1, f"expected one config row for {target}, found {len(rows)}"
tbl = rows[0]
name = f"{tbl.target_catalog}.{tbl.target_schema}.{tbl.target_table}"
jdbc_options = dif.get_source_system_option(f"{source_type}-{source_system}")

# column map, as in load_data_from_source_system
df_src = dif.load_source_table_columns(spark, jdbc_options, tbl, lg)
df_tgt = dif.load_target_table_columns(spark, tbl, lg)
audit = json.loads(tbl.audit_columns)
df_audit = spark.createDataFrame([(a["tgt_column"], a["dml_action"]) for a in audit], "tgt_column string, dml_action string")
df_tgt = df_tgt.join(df_audit, df_tgt["tgt_column_name"] == df_audit["tgt_column"], "left").drop(df_audit["tgt_column"])
df_column_map = dif.build_column_map(tbl, df_src, df_tgt, lg)
assert df_column_map is not None, "column map could not be built"
pk = dif.get_tgt_pkey_column_names(df_column_map)
ts = dif.get_insert_timestamp_column(df_column_map)

rows_before = spark.table(name).count()
version_before = spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").first().version
start = datetime.now(timezone.utc)
sync_rec = {"dedup_since_utc": None}                     # whole table
ok = dif.dedup_target_table(spark, tbl, df_column_map, lg, sync_rec)
end = datetime.now(timezone.utc)
rows_after = spark.table(name).count()
merges = [(h.version, (h.operationMetrics or {}).get("numTargetRowsDeleted"))
          for h in spark.sql(f"DESCRIBE HISTORY {name}").filter(f"version > {version_before} AND operation = 'MERGE'").collect()]

result = {"table": name, "dedup_scope_config": getattr(tbl, "dedup_scope", None), "scope_used": "table",
          "primary_key": pk, "insert_ts_column": ts, "ok": ok,
          "rows_before": rows_before, "rows_after": rows_after,
          "dedup_rows_deleted": sync_rec.get("dedup_rows_deleted"), "dedup_tied_keys": sync_rec.get("dedup_tied_keys"),
          "dedup_time_in_minutes": sync_rec.get("dedup_time_in_minutes"), "merge_commits": merges,
          "start_utc": start.isoformat(), "end_utc": end.isoformat(),
          "warnings_and_errors": [f"{m['level']}: {m['message'][:300]}" for m in buffer.take() if m["level"] in ("WARNING", "ERROR")]}
result["passed"] = bool(ok) and rows_before - rows_after == (sync_rec.get("dedup_rows_deleted") or 0)
dif.close_logging(lg)
print(json.dumps(result, indent=2, default=str))
if not result["passed"]:
    raise AssertionError(json.dumps(result, default=str))
dbutils.notebook.exit(json.dumps(result, default=str))

# Databricks notebook source
# Integration tests for fix-plan items 2.1 (de-dup, D3), 3.2 (liquid clustering, D6), 4.1 (OPTIMIZE FULL only
# when the cluster keys change) and 4.3 (housekeeping, D7)
# on scratch tables with known data. Creates and drops bi_test.db_jobctl.zz_dif_dedup_test and
# bi_test.db_jobctl.zz_dif_cluster_test. Does not touch the configured target tables. No HANA access needed.

import json, os, sys

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
deploy_root = "/Workspace" + os.path.dirname(os.path.dirname(notebook_path))
if deploy_root not in sys.path:
    sys.path.insert(0, deploy_root)

dbutils.widgets.text("catalog_name", "bi_test.db_jobctl")
dbutils.widgets.text("source_type", "saphana")
dbutils.widgets.text("source_system", "s4p")

# COMMAND ----------

import logging
from types import SimpleNamespace
from pyspark.sql import Row
import sap_databricks_sync_sdk.src.dataIngestionFramework as dif

catalog_schema = dbutils.widgets.get("catalog_name")
cfg = dif.source_system_init(spark, catalog_schema, dbutils.widgets.get("source_type"),
                             dbutils.widgets.get("source_system"), "%", "%")[0]
catalog, schema = cfg.target_catalog, cfg.target_schema

class ListHandler(logging.Handler):
    def __init__(self):
        super().__init__()
        self.records = []
    def emit(self, record):
        self.records.append((record.levelname, record.getMessage()))

lg = logging.getLogger("test_batch2_scratch")
lg.setLevel(logging.INFO)
lg.propagate = False
handler = ListHandler()
lg.handlers = [handler]

checks = {}

def tbl(name, **extra):
    base = dict(target_catalog=catalog, target_schema=schema, target_table=name, liquid_cluster_expression=None,
                target_table_exists_query=cfg.target_table_exists_query)
    base.update(extra)
    return SimpleNamespace(**base)

# COMMAND ----------

# I3 / 2.1 / 2.5: de-dup keeps the newest copy and keeps ties. Since fix plan 2.5 (owner, 2026-12-17) it checks
# the whole table on every run, also when no rows were loaded, so older copies of keys not loaded in this run
# (key D, left by an earlier failed de-dup) are removed too.
dedup_table = f"{catalog}.{schema}.zz_dif_dedup_test"
spark.sql(f"DROP TABLE IF EXISTS {dedup_table}")
spark.sql(f"""CREATE TABLE {dedup_table} (`K1` STRING NOT NULL, `/X/K2` INT NOT NULL, val STRING,
              zdtim_created_utc TIMESTAMP, zdtim_updated_utc TIMESTAMP)""")
rows = [  # key, val, created
    ("A", 1, "a-old",   "2026-01-01 00:00:00"), ("A", 1, "a-new1", "2026-07-01 00:00:00"), ("A", 1, "a-new2", "2026-07-02 00:00:00"),
    ("B", 1, "b-old",   "2026-01-01 00:00:00"), ("B", 1, "b-tie1", "2026-07-02 00:00:00"), ("B", 1, "b-tie2", "2026-07-02 00:00:00"),
    ("C", 1, "c-only",  "2026-07-01 00:00:00"),
    ("D", 1, "d-old1",  "2026-01-01 00:00:00"), ("D", 1, "d-old2", "2026-01-02 00:00:00"),
]
values = ", ".join(f"('{k}', {k2}, '{v}', TIMESTAMP'{ts}', TIMESTAMP'{ts}')" for k, k2, v, ts in rows)
spark.sql(f"INSERT INTO {dedup_table} VALUES {values}")
# 2.6: a RELY primary key, as on the real target tables (create_target_table_pkey adds RELY). With it Databricks
# treats the key as unique and removes "GROUP BY <key> HAVING count(*) > 1"; the de-dup must still find the copies.
spark.sql(f"ALTER TABLE {dedup_table} ADD CONSTRAINT zz_dif_dedup_test_pk PRIMARY KEY (`K1`, `/X/K2`) RELY")
groupby_dups = spark.sql(f"SELECT count(*) FROM (SELECT `K1`, `/X/K2` FROM {dedup_table} "
                         f"GROUP BY `K1`, `/X/K2` HAVING count(*) > 1)").first()[0]
expr_dups = spark.sql(f"SELECT count(*) FROM (SELECT concat_ws(chr(0), `K1`, cast(`/X/K2` AS string)) AS k "
                      f"FROM {dedup_table} GROUP BY concat_ws(chr(0), `K1`, cast(`/X/K2` AS string)) "
                      f"HAVING count(*) > 1)").first()[0]
checks["I3_rely_key_hides_group_by_duplicates"] = groupby_dups == 0 and expr_dups == 3   # A, B, D

column_map = spark.createDataFrame([
    Row(src_column_name="K1", tgt_column_name="K1", tgt_column_position=1, tgt_pk_column_name="K1", tgt_pk_column_position=1, dml_action=None),
    Row(src_column_name="/X/K2", tgt_column_name="/X/K2", tgt_column_position=2, tgt_pk_column_name="/X/K2", tgt_pk_column_position=2, dml_action=None),
    Row(src_column_name="val", tgt_column_name="val", tgt_column_position=3, tgt_pk_column_name=None, tgt_pk_column_position=None, dml_action=None),
    Row(src_column_name=None, tgt_column_name="zdtim_created_utc", tgt_column_position=4, tgt_pk_column_name=None, tgt_pk_column_position=None, dml_action="insert"),
    Row(src_column_name=None, tgt_column_name="zdtim_updated_utc", tgt_column_position=5, tgt_pk_column_name=None, tgt_pk_column_position=None, dml_action="insert,update"),
], "src_column_name string, tgt_column_name string, tgt_column_position int, tgt_pk_column_name string, tgt_pk_column_position int, dml_action string")

sync_rec = {"records_inserted": 0}      # 2.5: no rows loaded in this run; de-dup still runs on the whole table
ok = dif.dedup_target_table(spark, tbl("zz_dif_dedup_test"), column_map, lg, sync_rec)
remaining = sorted((r.K1, r.val) for r in spark.table(dedup_table).collect())
expected = sorted([("A", "a-new2"), ("B", "b-tie1"), ("B", "b-tie2"), ("C", "c-only"), ("D", "d-old2")])
checks["I3_dedup_returned_true"] = ok is True
checks["I3_dedup_rows"] = remaining == expected                       # D's older copy goes too (whole table)
checks["I3_every_key_kept"] = {k for k, _ in remaining} == {"A", "B", "C", "D"}
checks["I3_dedup_counts"] = sync_rec.get("dedup_rows_deleted") == 4 and sync_rec.get("dedup_tied_keys") == 1
checks["I3_tie_warning_logged"] = any(lvl == "WARNING" and "same newest" in msg for lvl, msg in handler.records)
checks["I3_metrics_logged"] = any("Deduplication Metrics:" in msg for _, msg in handler.records)
# 2.6: the older copies are removed by MERGE ... WHEN MATCHED THEN DELETE
dedup_ops = spark.sql(f"DESCRIBE HISTORY {dedup_table}").filter("operation IN ('MERGE', 'DELETE')").collect()
checks["I3_one_merge_commit"] = [h["operation"] for h in dedup_ops] == ["MERGE"]
checks["I3_merge_deleted_4_rows"] = bool(dedup_ops) and dedup_ops[0]["operationMetrics"].get("numTargetRowsDeleted") == "4"

# A second call finds nothing left (only the tie remains) and commits no DELETE
sync_rec2 = {"records_inserted": 0}
dif.dedup_target_table(spark, tbl("zz_dif_dedup_test"), column_map, lg, sync_rec2)
remaining2 = sorted((r.K1, r.val) for r in spark.table(dedup_table).collect())
checks["I3_second_call_no_change"] = remaining2 == expected and sync_rec2.get("dedup_rows_deleted") == 0
checks["I3_second_call_no_new_commit"] = \
    len(spark.sql(f"DESCRIBE HISTORY {dedup_table}").filter("operation IN ('MERGE', 'DELETE')").collect()) == 1
spark.sql(f"DROP TABLE IF EXISTS {dedup_table}")

# COMMAND ----------

# I7 / I8 / 3.2: clustering changes only when the config differs from the table
cluster_table = f"{catalog}.{schema}.zz_dif_cluster_test"
spark.sql(f"DROP TABLE IF EXISTS {cluster_table}")
spark.sql(f"CREATE TABLE {cluster_table} (`MANDT` STRING, `/PRA/DOC_NO` STRING, val INT)")
spark.sql(f"INSERT INTO {cluster_table} VALUES ('100', 'D1', 1), ('100', 'D2', 2)")

def cluster_ops():
    return spark.sql(f"DESCRIBE HISTORY {cluster_table}").filter("operation = 'CLUSTER BY'").count()

def state():
    return dif.get_table_clustering(spark, cluster_table, lg)

checks["I7_auto_applied"] = dif.sync_liquid_cluster(spark, tbl("zz_dif_cluster_test", liquid_cluster_expression="_AUTO_"), None, lg) and state()[0] is True
ops = cluster_ops()
dif.sync_liquid_cluster(spark, tbl("zz_dif_cluster_test", liquid_cluster_expression="_auto_"), None, lg)
checks["I7_auto_second_run_no_change"] = cluster_ops() == ops

rec_first = {"cluster_keys_changed": False}
checks["I8_columns_applied"] = dif.sync_liquid_cluster(spark, tbl("zz_dif_cluster_test", liquid_cluster_expression="MANDT, `/PRA/DOC_NO`"), None, lg, rec_first) \
    and state() == (False, ["MANDT", "/PRA/DOC_NO"])
ops = cluster_ops()
rec_second = {"cluster_keys_changed": False}
dif.sync_liquid_cluster(spark, tbl("zz_dif_cluster_test", liquid_cluster_expression="mandt, /PRA/DOC_NO"), None, lg, rec_second)
checks["I8_second_run_no_change"] = cluster_ops() == ops and state() == (False, ["MANDT", "/PRA/DOC_NO"])

# 4.1: OPTIMIZE FULL only in the sync that changed the keys; plain OPTIMIZE on the next sync
checks["4_1_flag_set_when_keys_changed"] = rec_first["cluster_keys_changed"] is True
checks["4_1_flag_not_set_when_unchanged"] = rec_second["cluster_keys_changed"] is False

def full_messages():
    return sum(1 for _, m in handler.records if "running OPTIMIZE FULL" in m and "zz_dif_cluster_test" in m)

def optimize_ops():
    return spark.sql(f"DESCRIBE HISTORY {cluster_table}").filter("operation = 'OPTIMIZE'") \
        .orderBy("version", ascending=False).select("operationParameters").collect()

checks["4_1_full_run_ok"] = dif.vacuum_and_optimize(spark, tbl("zz_dif_cluster_test", liquid_cluster_expression="MANDT, /PRA/DOC_NO"), lg, rec_first) is True
checks["4_1_full_logged"] = full_messages() == 1
opt_after_full = optimize_ops()
checks["4_1_plain_run_ok"] = dif.vacuum_and_optimize(spark, tbl("zz_dif_cluster_test", liquid_cluster_expression="MANDT, /PRA/DOC_NO"), lg, rec_second) is True
checks["4_1_plain_not_full"] = full_messages() == 1
opt_after_plain = optimize_ops()
optimize_history = {"after_full": [r.operationParameters for r in opt_after_full[:1]],
                    "after_plain": [r.operationParameters for r in opt_after_plain[:1]]}
# D6 (owner, 2026-12-16): no expression switches the table to automatic clustering, once
checks["D6_null_switches_to_auto"] = dif.sync_liquid_cluster(spark, tbl("zz_dif_cluster_test", liquid_cluster_expression=None), None, lg) \
    and state()[0] is True
ops = cluster_ops()
dif.sync_liquid_cluster(spark, tbl("zz_dif_cluster_test", liquid_cluster_expression=None), None, lg)
checks["D6_null_second_run_no_change"] = cluster_ops() == ops
checks["typo_returns_false"] = dif.sync_liquid_cluster(spark, tbl("zz_dif_cluster_test", liquid_cluster_expression="_ATUO_"), None, lg) is False

# 4.3: housekeeping runs and logs its timings
checks["4_3_housekeeping_ok"] = dif.vacuum_and_optimize(spark, tbl("zz_dif_cluster_test", liquid_cluster_expression="MANDT, /PRA/DOC_NO"), lg) is True
checks["4_3_timings_logged"] = any("OPTIMIZE for" in m and "completed" in m for _, m in handler.records) and \
    any("VACUUM for" in m and "completed" in m for _, m in handler.records)
spark.sql(f"DROP TABLE IF EXISTS {cluster_table}")

# COMMAND ----------

result = {"passed": all(checks.values()), "checks": checks, "remaining_after_dedup": remaining, "remaining_whole_table": remaining2,
          "optimize_history": optimize_history,
          "log": [m for m in handler.records if m[0] in ("WARNING", "ERROR")][:20]}
print(json.dumps(result, indent=2, default=str))
if not result["passed"]:
    raise AssertionError(json.dumps(result, default=str))
dbutils.notebook.exit(json.dumps(result, default=str))

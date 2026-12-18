# Databricks notebook source
# Dev test for fix-plan item 5.19 (owner, 2026-12-18): a new table whose computed columns, audit columns or
# post_creation_sql fail is dropped (it is empty) and the table fails; a complete setup creates the table.
# Uses scratch table bi_test.db_jobctl.zz_dif_setup_test (created and dropped) and the real table-creation code
# on Databricks. No HANA access: the source column metadata is built in the notebook, and the HANA-backed table
# comment and column tag steps are replaced by no-ops (they stay log-and-continue and are not part of 5.19).

import json, logging, os, sys

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
deploy_root = "/Workspace" + os.path.dirname(os.path.dirname(notebook_path))
if deploy_root not in sys.path:
    sys.path.insert(0, deploy_root)

dbutils.widgets.text("catalog_name", "bi_test.db_jobctl")
dbutils.widgets.text("source_type", "saphana")
dbutils.widgets.text("source_system", "s4p")
dbutils.widgets.text("base_table", "tj30")

# COMMAND ----------

import sap_databricks_sync_sdk.src.dataIngestionFramework as dif
from pyspark.sql import Row

catalog_name = dbutils.widgets.get("catalog_name")
source_type = dbutils.widgets.get("source_type")
source_system = dbutils.widgets.get("source_system")
base_table = dbutils.widgets.get("base_table")


class ListHandler(logging.Handler):
    def __init__(self):
        super().__init__()
        self.records = []

    def emit(self, record):
        self.records.append((record.levelname, record.getMessage()))


lg = logging.getLogger("dif_item5_19")
lg.setLevel(logging.INFO)
lg.propagate = False
handler = ListHandler()
lg.handlers = [handler]

base = [r for r in dif.source_system_init(spark, catalog_name, source_type, source_system, "%", "%")
        if r.target_table == base_table][0]
scratch = "zz_dif_setup_test"
name = f"{base.target_catalog}.{base.target_schema}.{scratch}"
dif.add_target_table_comments = lambda *a, **k: True        # HANA-backed, log-and-continue: not tested here
dif.add_target_table_column_tags = lambda *a, **k: True

df_src = spark.createDataFrame([
    ("K", 1, "NVARCHAR", "NOT NULL", "K", 1, "string", "NOT NULL", "Key"),
    ("X", 2, "NVARCHAR", "NULL", None, None, "string", "", "Value"),
], "src_column_name string, src_column_position int, src_data_type string, src_null_status string, "
   "src_pk_column_name string, src_pk_column_position int, tgt_data_type string, tgt_null_status string, "
   "src_column_comment string")

GOOD_COMPUTED = json.dumps([{"tgt_column": "K_X", "tgt_column_type": "string", "src_column_expression": "(src.K||src.X)"}])
BAD_COMPUTED = json.dumps([{"tgt_column": "K_X", "tgt_column_type": "not_a_type", "src_column_expression": "(src.K||src.X)"}])
GOOD_PCS = f"ALTER TABLE {name} SET TBLPROPERTIES ('dif.test' = 'post_creation_sql')"
BAD_PCS = f"ALTER TABLE {name} ADD PRIMARY KEY (NO_SUCH_COLUMN)"
BAD_AUDIT = json.dumps([{"dml_action": "insert", "tgt_column": "zdtim_created_utc", "tgt_column_type": "timestamp",
                         "tgt_column_nullability": "not null", "tgt_column_default": "no_such_function()"}])


def row(**extra):
    values = {**base.asDict(), "target_table": scratch, "computed_column": GOOD_COMPUTED, "post_creation_sql": GOOD_PCS,
              "timestamp_expression": None, "timestamp_query": None}
    values.update(extra)
    return Row(**values)


checks, details = {}, {}


def case(label, tbl):
    spark.sql(f"DROP TABLE IF EXISTS {name}")
    start = len(handler.records)
    sync_rec = dif.init_sync_rec(tbl)
    result = dif.check_and_create_target_table(spark, {}, tbl, df_src, sync_rec, lg)
    exists = spark.catalog.tableExists(name)
    details[label] = {"result": result, "table_exists": exists, "error": sync_rec.get("error"),
                      "log": [f"{lvl}: {m[:160]}" for lvl, m in handler.records[start:] if lvl in ("ERROR", "WARNING")][:6]}
    return result, exists, sync_rec


# complete setup: created with the computed and audit columns, post_creation_sql applied
result, exists, sync_rec = case("complete", row())
cols = [f.name for f in spark.table(name).schema.fields] if exists else []
props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {name}").collect()} if exists else {}
checks["complete_setup_creates_table"] = result == "Yes" and exists and sync_rec.get("error") is None
checks["complete_setup_has_all_columns"] = cols == ["K", "X", "K_X", "zdtim_created_utc", "zdtim_updated_utc"]
checks["complete_setup_ran_post_creation_sql"] = props.get("dif.test") == "post_creation_sql"
details["complete"]["columns"] = cols

for label, tbl, reason in [
    ("bad_computed_column", row(computed_column=BAD_COMPUTED), "adding the computed columns failed"),
    ("bad_post_creation_sql", row(post_creation_sql=BAD_PCS), "post_creation_sql failed"),
    ("bad_audit_column_default", row(audit_columns=BAD_AUDIT), "adding the audit columns failed"),
]:
    result, exists, sync_rec = case(label, tbl)
    checks[f"{label}_table_fails"] = result == "No"
    checks[f"{label}_new_table_dropped"] = not exists
    checks[f"{label}_error_names_the_step"] = reason in (sync_rec.get("error") or "") and "dropped" in sync_rec["error"]

# an existing table is never dropped, even with a bad setup in the config
spark.sql(f"DROP TABLE IF EXISTS {name}")
spark.sql(f"CREATE TABLE {name} (K STRING NOT NULL, X STRING)")
sync_rec = dif.init_sync_rec(row(computed_column=BAD_COMPUTED))
result = dif.check_and_create_target_table(spark, {}, row(computed_column=BAD_COMPUTED), df_src, sync_rec, lg)
checks["existing_table_kept"] = result == "Yes" and spark.catalog.tableExists(name)
spark.sql(f"DROP TABLE IF EXISTS {name}")
checks["scratch_table_dropped"] = not spark.catalog.tableExists(name)

result = {"passed": all(checks.values()), "checks": checks, "details": details}
print(json.dumps(result, indent=2, default=str))
if not result["passed"]:
    raise AssertionError(json.dumps(result, default=str))
dbutils.notebook.exit(json.dumps(result, default=str))

# Databricks notebook source
# Integration tests for fix-plan batch 3: items 3.1 (I6, post_creation_sql) and 3.4 (audit_columns validation).
#
# I6 (3.1): creates the target table of widget i6_table (default acdoca) with the real table-creation step
#     (load_source_table_columns + check_and_create_target_table). No data is loaded, because ACDOCA has
#     billions of rows. The table must not exist before the test. Checks: the table is created, the
#     post_creation_sql ran in Databricks (log line, no error), its primary key was added before the audit
#     columns (so it came from post_creation_sql, not from the later create_target_table_pkey step), and the
#     primary key columns match the post_creation_sql. The created table (0 rows) is left in place; the step
#     also writes an empty timestamps row, as a normal first sync does.
# 3.4: runs sync_sap_data_to_raw with the config rows' audit_columns replaced by invalid values (NULL, "[]",
#     an entry without dml_action). Checks: the run returns False, logs the validation error, and no table
#     is touched. No config rows are changed.
# Requires the HANA JDBC driver (ngdbc.jar) on the cluster.

import glob, json, logging, os, re, sys

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
deploy_root = "/Workspace" + os.path.dirname(os.path.dirname(notebook_path))
if deploy_root not in sys.path:
    sys.path.insert(0, deploy_root)

dbutils.widgets.text("catalog_name", "bi_test.db_jobctl")
dbutils.widgets.text("source_type", "saphana")
dbutils.widgets.text("source_system", "s4p")
dbutils.widgets.text("i6_table", "acdoca")
dbutils.widgets.text("audit_category", "MISC")

# COMMAND ----------

import sap_databricks_sync_sdk.src.dataIngestionFramework as dif
from pyspark.sql import Row

catalog_name = dbutils.widgets.get("catalog_name")
source_type = dbutils.widgets.get("source_type")
source_system = dbutils.widgets.get("source_system")
i6_table = dbutils.widgets.get("i6_table")
audit_category = dbutils.widgets.get("audit_category")
jdbc_options = dif.get_source_system_option(f"{source_type}-{source_system}")

class ListHandler(logging.Handler):
    def __init__(self):
        super().__init__()
        self.records = []
    def emit(self, record):
        self.records.append((record.levelname, record.getMessage()))

checks, details = {}, {}

# ---------------------------------------------------------------- I6 (3.1)
rows = [r for r in dif.source_system_init(spark, catalog_name, source_type, source_system, "%", "%") if r.target_table == i6_table]
assert len(rows) == 1, f"expected one config row for {i6_table}, found {len(rows)}"
row = rows[0]
name = f"{row.target_catalog}.{row.target_schema}.{row.target_table}"
assert not spark.catalog.tableExists(name), f"{name} must not exist before the I6 test"
pcs = (row.post_creation_sql or "").strip()
assert pcs, f"{i6_table} has no post_creation_sql"
expected_pk = [c.strip().strip("`") for c in re.search(r"primary\s+key\s*\(([^)]*)\)", pcs, re.I).group(1).split(",")]

lg = logging.getLogger("dif_batch3_i6")
lg.setLevel(logging.INFO)
lg.propagate = False
handler = ListHandler()
lg.handlers = [handler]

df_src = dif.load_source_table_columns(spark, jdbc_options, row, lg)

# record every query in order: (via JDBC?, query, succeeded?)
real_exec_query = dif.exec_query
executed = []
def recording_exec_query(dif_spark, jdbc_option, query_str, lg=None, raise_on_error=False):
    try:
        df = real_exec_query(dif_spark, jdbc_option, query_str, lg, raise_on_error)
    except Exception:
        executed.append((bool(jdbc_option), query_str, False))
        raise
    executed.append((bool(jdbc_option), query_str, df is not None))
    return df
dif.exec_query = recording_exec_query
created = dif.check_and_create_target_table(spark, jdbc_options, row, df_src, dif.init_sync_rec(row), lg)
dif.exec_query = real_exec_query

hist = spark.sql(f"DESCRIBE HISTORY {name}").orderBy("version").collect()
ops = [(h["version"], h["operation"]) for h in hist]
audit_cols = [a["tgt_column"] for a in json.loads(row.audit_columns)]
pcs_index = next((i for i, (jdbc, q, ok) in enumerate(executed) if q.strip() == pcs), None)
pcs_entry = executed[pcs_index] if pcs_index is not None else None
first_audit_index = next((i for i, (jdbc, q, ok) in enumerate(executed)
                          if "ADD COLUMN" in q.upper() and any(c in q for c in audit_cols)), None)
rely_pk_queries = [q for jdbc, q, ok in executed if "ADD PRIMARY KEY" in q.upper() and q.strip() != pcs]
pk_cols = [r[0] for r in spark.sql(f"""
    SELECT kcu.column_name FROM {row.target_catalog}.information_schema.table_constraints tc
    JOIN {row.target_catalog}.information_schema.key_column_usage kcu
      ON tc.constraint_name = kcu.constraint_name AND tc.table_schema = kcu.table_schema AND tc.table_name = kcu.table_name
    WHERE tc.constraint_type = 'PRIMARY KEY' AND tc.table_schema = '{row.target_schema}' AND tc.table_name = '{row.target_table}'
    ORDER BY kcu.ordinal_position""").collect()]
columns = [f.name for f in spark.table(name).schema.fields]
errors = [m for lvl, m in handler.records if lvl == "ERROR"]

checks.update({
    "I6_table_created": created == "Yes" and spark.catalog.tableExists(name),
    "I6_post_creation_sql_ran_in_databricks": pcs_entry is not None and pcs_entry[0] is False and pcs_entry[2] is True,
    "I6_post_creation_sql_logged_as_applied": any(lvl == "INFO" and "post_creation_sql applied" in m for lvl, m in handler.records),
    "I6_no_error_for_post_creation_sql": not any(pcs in m for m in errors),
    "I6_post_creation_sql_before_audit_columns": None not in (pcs_index, first_audit_index) and pcs_index < first_audit_index,
    "I6_pk_not_added_by_later_step": rely_pk_queries == [],
    "I6_pk_columns_match_post_creation_sql": [c.upper() for c in pk_cols] == [c.upper() for c in expected_pk],
    "I6_audit_columns_added": all(c in columns for c in audit_cols),
    "I6_no_rows_loaded": spark.table(name).count() == 0,
})
details["I6"] = {"table": name, "operations": ops, "pk_columns": pk_cols, "expected_pk": expected_pk,
                 "queries": [(("JDBC" if j else "spark.sql"), q[:160], ok) for j, q, ok in executed], "errors": errors[:10]}

# ---------------------------------------------------------------- 3.4: invalid audit_columns stop the run
real_source_system_init = dif.source_system_init
log_dir = f"/dbfs/tmp/{source_type}_{source_system}"
prefix = f"{source_system}_to_databricks_{audit_category}_IntraDaily"
audit_cases = {"null": None, "empty_list": "[]", "missing_dml_action": '[{"tgt_column": "zdtim_created_utc"}]'}
config_rows = real_source_system_init(spark, catalog_name, source_type, source_system, audit_category, "IntraDaily")
start_versions = {f"{r.target_catalog}.{r.target_schema}.{r.target_table}":
                  spark.sql(f"DESCRIBE HISTORY {r.target_catalog}.{r.target_schema}.{r.target_table} LIMIT 1").first()["version"]
                  for r in config_rows}
details["3_4"] = {}
for case, value in audit_cases.items():
    def patched_init(*args, _value=value, **kwargs):
        return [Row(**{**r.asDict(), "audit_columns": _value}) for r in real_source_system_init(*args, **kwargs)]
    dif.source_system_init = patched_init
    before = set(glob.glob(f"{log_dir}/{prefix}_*.log"))
    status = dif.sync_sap_data_to_raw(spark, catalog_name, source_type, source_system, audit_category, "IntraDaily")
    dif.source_system_init = real_source_system_init
    logs = sorted(glob.glob(f"{log_dir}/{prefix}_*.log"), key=os.path.getmtime)
    log_text = open(logs[-1], encoding="utf-8").read() if logs else ""
    checks[f"3_4_{case}_run_returned_false"] = status is False
    checks[f"3_4_{case}_validation_error_logged"] = "Invalid source_system.audit_columns" in log_text
    checks[f"3_4_{case}_no_table_started"] = "Sync started for table:" not in log_text
    details["3_4"][case] = [line for line in log_text.splitlines() if "audit_columns" in line][:3]
end_versions = {n: spark.sql(f"DESCRIBE HISTORY {n} LIMIT 1").first()["version"] for n in start_versions}
checks["3_4_no_table_changed"] = end_versions == start_versions

result = {"passed": all(checks.values()), "checks": checks, "details": details}
print(json.dumps(result, indent=2, default=str))
if not result["passed"]:
    raise AssertionError(json.dumps(result, default=str))
dbutils.notebook.exit(json.dumps(result, default=str))

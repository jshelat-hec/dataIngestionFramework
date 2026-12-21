# Databricks notebook source
# Dev test for fix-plan item 3.5 (owner, 2026-12-21: option A). sync_liquid_cluster checks a column-list
# liquid_cluster_expression against the target table's columns before the ALTER, does not apply an invalid list,
# and records every clustering problem in sync_rec["warnings"], which the Sync Summary and the parsed run summary
# ("Warnings" column) show. A clustering problem does not fail the table (D2).
#
# Part A: scratch table bi_test.db_jobctl.zz_dif_cluster_valid_test (created and dropped), no HANA. Invalid lists
#     (typo, missing column, binary and boolean keys, five keys, a repeated key, an empty entry) return False,
#     add one warning each, and commit no CLUSTER BY; a valid list with different case and a special-character
#     column is applied. At the end, the notebook runs ALTER TABLE ... CLUSTER BY on the binary and the boolean
#     column directly and records what Databricks does (details only, not a check).
# Part B: sync_sap_data_to_raw for category MISC with the tj30 config row patched in memory to
#     liquid_cluster_expression = 'MANDT, NOPE' (no config row is changed). Checks: the run returns True; tj30 and
#     tj30t complete; tj30 keeps its clustering and gets no CLUSTER BY commit and no OPTIMIZE FULL; the log and the
#     parsed summary carry the warning for tj30 only; the printed CSV keeps it in one field. Loads data into tj30
#     and tj30t (wipeNload, about 1,600 rows), as the MISC runs do. Requires the HANA JDBC driver (ngdbc.jar).

import csv, glob, io, json, logging, os, sys
from types import SimpleNamespace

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
catalog, schema = catalog_name.split(".")
checks, details = {}, {}


class ListHandler(logging.Handler):
    def __init__(self):
        super().__init__()
        self.records = []

    def emit(self, record):
        self.records.append((record.levelname, record.getMessage()))


lg = logging.getLogger("dif_item3_5")
lg.setLevel(logging.INFO)
lg.propagate = False
handler = ListHandler()
lg.handlers = [handler]

# ---------------------------------------------------------------- Part A: scratch table
scratch = "zz_dif_cluster_valid_test"
name = f"{catalog}.{schema}.{scratch}"
spark.sql(f"DROP TABLE IF EXISTS {name}")
spark.sql(f"CREATE TABLE {name} (MANDT STRING, STSMA STRING, `/PRA/DOC_NO` STRING, GJAHR DECIMAL(4,0), "
          f"ERDAT DATE, RAW BINARY, FLAG BOOLEAN) TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
spark.sql(f"INSERT INTO {name} VALUES ('100', 'S1', 'D1', 2026, DATE'2026-12-21', X'01', true)")


def tbl(expression):
    return SimpleNamespace(target_catalog=catalog, target_schema=schema, target_table=scratch,
                           liquid_cluster_expression=expression)


def cluster_ops():
    return spark.sql(f"DESCRIBE HISTORY {name}").filter("operation = 'CLUSTER BY'").count()


types = dif.get_table_column_types(spark, name, lg)
details["A_column_types"] = types
checks["A_column_types_read"] = types == {"MANDT": "string", "STSMA": "string", "/PRA/DOC_NO": "string",
                                          "GJAHR": "decimal", "ERDAT": "date", "RAW": "binary", "FLAG": "boolean"}

invalid = {
    "typo": ("_ATUO_", "not a column of the table: _ATUO_"),
    "missing_column": ("MANDT, NOPE", "not a column of the table: NOPE"),
    "binary_key": ("MANDT, RAW", "type not supported for a clustering key: RAW (binary)"),
    "boolean_key": ("FLAG", "type not supported for a clustering key: FLAG (boolean)"),
    "five_keys": ("MANDT, STSMA, `/PRA/DOC_NO`, GJAHR, ERDAT", "5 keys; Databricks allows at most 4"),
    "repeated_key": ("MANDT, mandt", "listed more than once: MANDT"),
    "empty_entry": ("MANDT,, STSMA", "the list has an empty entry"),
}
ops_before = cluster_ops()
for label, (expression, problem) in invalid.items():
    rec = dif.init_sync_rec(SimpleNamespace(source_system="s4p", source_schema="S", source_table="T",
                                            target_catalog=catalog, target_schema=schema, target_table=scratch))
    result = dif.sync_liquid_cluster(spark, tbl(expression), None, lg, rec)
    warnings = rec["warnings"]
    details[f"A_{label}"] = {"result": result, "warnings": warnings}
    checks[f"A_{label}_not_applied"] = result is False and rec["cluster_keys_changed"] is False
    checks[f"A_{label}_one_warning_naming_the_problem"] = len(warnings) == 1 and problem in warnings[0] \
        and f"'{expression}'" in warnings[0] and any(lvl == "WARNING" and m == warnings[0] for lvl, m in handler.records)
checks["A_invalid_lists_committed_no_cluster_by"] = cluster_ops() == ops_before
checks["A_table_still_unclustered"] = dif.get_table_clustering(spark, name, lg) == (False, [])

rec_ok = {"cluster_keys_changed": False, "warnings": []}
result = dif.sync_liquid_cluster(spark, tbl("mandt, `/PRA/DOC_NO`, GJAHR, ERDAT"), None, lg, rec_ok)
state = dif.get_table_clustering(spark, name, lg)
details["A_valid"] = {"result": result, "sync_rec": rec_ok, "clustering": state}
checks["A_valid_list_applied"] = result is True and rec_ok == {"cluster_keys_changed": True, "warnings": []} \
    and [c.lower() for c in state[1]] == ["mandt", "/pra/doc_no", "gjahr", "erdat"] and cluster_ops() == ops_before + 1

# What Databricks itself does with the two types the validation rejects (details only)
for column in ["RAW", "FLAG"]:
    try:
        spark.sql(f"ALTER TABLE {name} CLUSTER BY (`{column}`)")
        details[f"A_databricks_cluster_by_{column}"] = {"accepted": True, "clustering": dif.get_table_clustering(spark, name, lg)}
    except Exception as err:
        details[f"A_databricks_cluster_by_{column}"] = {"accepted": False, "error": str(err)[:300]}

spark.sql(f"DROP TABLE IF EXISTS {name}")
checks["A_scratch_table_dropped"] = not spark.catalog.tableExists(name)

# COMMAND ----------

# ---------------------------------------------------------------- Part B: MISC sync with tj30 patched in memory
category = "MISC"
real_source_system_init = dif.source_system_init
config_rows = real_source_system_init(spark, catalog_name, source_type, source_system, category, "IntraDaily")
patched_rows = [r for r in config_rows if r.target_table == patched_table]
assert len(patched_rows) == 1, f"expected one {category} config row for {patched_table}"
pr = patched_rows[0]
patched_name = f"{pr.target_catalog}.{pr.target_schema}.{pr.target_table}"
bad_expression = "MANDT, NOPE"
clustering_before = dif.get_table_clustering(spark, patched_name, lg)
version_before = spark.sql(f"DESCRIBE HISTORY {patched_name} LIMIT 1").first().version


def patched_init(*args, **kwargs):
    return [Row(**{**r.asDict(), "liquid_cluster_expression": bad_expression}) if r.target_table == patched_table else r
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
rows = {r["Target Table"]: r for r in summary.to_dict("records")}
expected = (f"Liquid clustering for {patched_name} not changed: liquid_cluster_expression '{bad_expression}' "
            f"is not valid: not a column of the table: NOPE. Fix the config row.")
history = spark.sql(f"DESCRIBE HISTORY {patched_name}").filter(f"version > {version_before}")
new_ops = [(r.operation, (r.operationParameters or {}).get("isFull")) for r in history.orderBy("version").collect()]
clustering_after = dif.get_table_clustering(spark, patched_name, lg)
csv_rows = list(csv.reader(io.StringIO(dif.parse_sync_log(log_path).to_csv(sep=";", index=False)), delimiter=";"))
csv_warnings = {r[csv_rows[0].index("Target Table")]: r[csv_rows[0].index("Warnings")] for r in csv_rows[1:]}
others = [t for t in rows if t != patched_name]

checks.update({
    "B_run_returned_true": status is True,
    "B_all_tables_completed": len(rows) == len(config_rows) and all(r["Sync Status"] == "completed" for r in rows.values()),
    "B_patched_table_loaded": (rows.get(patched_name, {}).get("Records Inserted") or 0) > 0,
    "B_warning_logged": any("WARNING" in line and expected in line for line in log_text.splitlines()),
    "B_warning_in_parsed_summary": rows.get(patched_name, {}).get("Warnings") == expected,
    "B_no_warning_for_other_tables": all(rows[t].get("Warnings") is None for t in others),
    "B_warning_in_printed_csv": csv_warnings.get(patched_name) == expected,
    "B_clustering_unchanged": clustering_after == clustering_before and clustering_before[1] != [],
    "B_no_cluster_by_commit": all(op != "CLUSTER BY" for op, _ in new_ops),
    "B_no_optimize_full": all(full != "true" for op, full in new_ops if op == "OPTIMIZE")
                          and f"Cluster keys of {patched_name} changed" not in log_text,
})
details["B"] = {"log": log_path, "status": status, "patched": patched_name, "expression": bad_expression,
                "clustering_before": clustering_before, "clustering_after": clustering_after, "new_ops": new_ops,
                "tables": summary[["Target Table", "Sync Status", "Records Inserted", "Warnings"]].to_dict("records")}

result = {"passed": all(checks.values()), "checks": checks, "details": details}
print(json.dumps(result, indent=2, default=str))
if not result["passed"]:
    raise AssertionError(json.dumps(result, default=str))
dbutils.notebook.exit(json.dumps(result, default=str))

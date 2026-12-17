# Databricks notebook source
# Dev check of source_system.source_table_metadata_query, part 2 (follows test_metadata_query_acdoca, Dev run
# 867483527408083, where the query found no primary key for ACDOCA). Read-only: creates and changes nothing.
#
# For each table in widget tables (config rows whose target tables already exist, created earlier by version 3
# with this query), runs load_source_table_columns on HANA and checks:
#   - every tgt_data_type is valid; the source primary key is found
#   - the source primary key equals the target table's primary key
#   - column names, Spark types and nullability equal the existing target table (computed and audit columns excluded)
# Informational: SYS.INDEXES and SYS.CONSTRAINTS rows for the tables in widget index_tables (default ACDOCA),
# to show how HANA records their primary key.
# Requires the HANA JDBC driver (ngdbc.jar) on the cluster.

import json, logging, os, re, sys

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
deploy_root = "/Workspace" + os.path.dirname(os.path.dirname(notebook_path))
if deploy_root not in sys.path:
    sys.path.insert(0, deploy_root)

dbutils.widgets.text("catalog_name", "bi_test.db_jobctl")
dbutils.widgets.text("source_type", "saphana")
dbutils.widgets.text("source_system", "s4p")
dbutils.widgets.text("tables", "fagl_011zc,tj30,tj30t,pra_acc_doc_hdr,pra_acct_doc,bkpf,bseg")
dbutils.widgets.text("index_tables", "ACDOCA")

# COMMAND ----------

import sap_databricks_sync_sdk.src.dataIngestionFramework as dif

catalog_name = dbutils.widgets.get("catalog_name")
source_type = dbutils.widgets.get("source_type")
source_system = dbutils.widgets.get("source_system")
tables = [t.strip() for t in dbutils.widgets.get("tables").split(",") if t.strip()]
index_tables = [t.strip() for t in dbutils.widgets.get("index_tables").split(",") if t.strip()]
jdbc_options = dif.get_source_system_option(f"{source_type}-{source_system}")


class ListHandler(logging.Handler):
    def __init__(self):
        super().__init__()
        self.records = []

    def emit(self, record):
        self.records.append((record.levelname, record.getMessage()))


lg = logging.getLogger("dif_metadata_query_pk")
lg.setLevel(logging.INFO)
lg.propagate = False
handler = ListHandler()
lg.handlers = [handler]

known_types = {"string", "bigint", "binary", "boolean", "date", "double", "int", "float", "timestamp", "smallint", "tinyint"}
config = {r.target_table: r for r in dif.source_system_init(spark, catalog_name, source_type, source_system, "%", "%")}
checks, details = {}, {}

for table in tables:
    row = config.get(table)
    if row is None:
        checks[f"{table}_config_row"] = False
        continue
    name = f"{row.target_catalog}.{row.target_schema}.{row.target_table}"
    df_src = dif.load_source_table_columns(spark, jdbc_options, row, lg)
    checks[f"{table}_query_ran"] = df_src is not None
    if df_src is None:
        continue
    src = [r.asDict() for r in df_src.orderBy("src_column_position").collect()]
    src_pk = [r["src_pk_column_name"] for r in sorted((r for r in src if r["src_pk_column_name"]), key=lambda r: r["src_pk_column_position"])]
    tgt_pk = [r[0] for r in spark.sql(f"""
        SELECT kcu.column_name FROM {row.target_catalog}.information_schema.table_constraints tc
        JOIN {row.target_catalog}.information_schema.key_column_usage kcu
          ON tc.constraint_name = kcu.constraint_name AND tc.table_schema = kcu.table_schema AND tc.table_name = kcu.table_name
        WHERE tc.constraint_type = 'PRIMARY KEY' AND tc.table_schema = '{row.target_schema}' AND tc.table_name = '{row.target_table}'
        ORDER BY kcu.ordinal_position""").collect()]
    extra = [c["tgt_column"] for c in json.loads(row.computed_column)] if (row.computed_column or "").strip() else []
    extra += [a["tgt_column"] for a in json.loads(row.audit_columns)]
    fields = {f.name: f for f in spark.table(name).schema.fields if f.name not in extra}
    bad_types = [(r["src_column_name"], r["tgt_data_type"]) for r in src
                 if not (r["tgt_data_type"] in known_types or re.fullmatch(r"decimal\(\d+,\d+\)", r["tgt_data_type"] or ""))]
    type_diffs = [(r["src_column_name"], r["tgt_data_type"], fields[r["src_column_name"]].dataType.simpleString())
                  for r in src if r["src_column_name"] in fields
                  and fields[r["src_column_name"]].dataType.simpleString() != r["tgt_data_type"]]
    null_diffs = [r["src_column_name"] for r in src if r["src_column_name"] in fields
                  and fields[r["src_column_name"]].nullable != (r["tgt_null_status"] != "NOT NULL")]
    checks[f"{table}_types_valid"] = len(src) > 0 and not bad_types
    checks[f"{table}_source_pk_found"] = len(src_pk) > 0
    checks[f"{table}_source_pk_equals_target_pk"] = [c.upper() for c in src_pk] == [c.upper() for c in tgt_pk]
    checks[f"{table}_columns_equal_target"] = [r["src_column_name"] for r in src] == list(fields)
    checks[f"{table}_types_equal_target"] = not type_diffs
    checks[f"{table}_nullability_equal_target"] = not null_diffs
    details[table] = {"columns": len(src), "source_pk": src_pk, "target_pk": tgt_pk,
                      "only_in_source": [r["src_column_name"] for r in src if r["src_column_name"] not in fields][:20],
                      "only_in_target": [c for c in fields if c not in {r["src_column_name"] for r in src}][:20],
                      "bad_types": bad_types[:10], "type_diffs": type_diffs[:10], "null_diffs": null_diffs[:10]}
    df_src.unpersist()

# informational: how HANA records the primary key of the index_tables
for t in index_tables:
    schema = next((r.source_schema for r in config.values() if r.source_table.upper() == t.upper()), "SAPHANADB")
    try:
        idx = dif.exec_query(spark, jdbc_options, f"""select index_name, index_type, "CONSTRAINT" from sys.indexes
                             where schema_name = '{schema}' and table_name = '{t}' order by index_name""", lg)
        con = dif.exec_query(spark, jdbc_options, f"""select constraint_name, column_name, position, is_primary_key, is_unique_key
                             from sys.constraints where schema_name = '{schema}' and table_name = '{t}'
                             order by constraint_name, position""", lg)
        details[f"hana_{t}"] = {"indexes": [r.asDict() for r in idx.collect()][:20] if idx is not None else "query failed",
                                "constraints": [r.asDict() for r in con.collect()][:40] if con is not None else "query failed"}
    except Exception as err:
        details[f"hana_{t}"] = f"not read: {err}"

details["errors"] = [m[:300] for lvl, m in handler.records if lvl == "ERROR"][:10]
result = {"passed": all(checks.values()), "checks": checks, "details": details}
print(json.dumps(result, indent=2, default=str))
if not result["passed"]:
    raise AssertionError(json.dumps(result, default=str))
dbutils.notebook.exit(json.dumps(result, default=str))

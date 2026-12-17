# Databricks notebook source
# Dev check of source_system.source_table_metadata_query after its single quotes were restored (2026-12-17).
#
# Re-creates the target table of widget table (default acdoca) with the real table-creation step
# (load_source_table_columns + check_and_create_target_table). No data is loaded (ACDOCA has billions of rows).
# The table must not exist before the test. The step also writes an empty timestamps row, as a first sync does.
#
# Checks:
#   - the stored query is the restored text (md5 of widget expected_md5, 144 single quotes)
#   - the query runs on HANA over JDBC and returns every expected column, one row per source column
#   - every tgt_data_type is a known Spark type (no 'unknown', no NULL); decimals are well-formed decimal(p,s)
#   - src_null_status / tgt_null_status hold 'NOT NULL' / 'NULL' / '' (the quoted literals)
#   - the source primary key is found (ic join on 'PRIMARY KEY') and matches post_creation_sql
#   - the table is created; its columns, Spark types, nullability and column comments match the query result,
#     followed by the computed and audit columns; primary key from post_creation_sql; 0 rows; no ERROR logged
# Informational only: column and type differences against the version 2 Dev table dev_raw.sap.<table>.
# Requires the HANA JDBC driver (ngdbc.jar) on the cluster.

import hashlib, json, logging, os, re, sys

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
deploy_root = "/Workspace" + os.path.dirname(os.path.dirname(notebook_path))
if deploy_root not in sys.path:
    sys.path.insert(0, deploy_root)

dbutils.widgets.text("catalog_name", "bi_test.db_jobctl")
dbutils.widgets.text("source_type", "saphana")
dbutils.widgets.text("source_system", "s4p")
dbutils.widgets.text("table", "acdoca")
dbutils.widgets.text("expected_md5", "465f8d5831405b07883d83d69c1c0388")
dbutils.widgets.text("v2_table", "dev_raw.sap.acdoca")

# COMMAND ----------

import sap_databricks_sync_sdk.src.dataIngestionFramework as dif

catalog_name = dbutils.widgets.get("catalog_name")
source_type = dbutils.widgets.get("source_type")
source_system = dbutils.widgets.get("source_system")
table = dbutils.widgets.get("table")
expected_md5 = dbutils.widgets.get("expected_md5")
v2_table = dbutils.widgets.get("v2_table")
jdbc_options = dif.get_source_system_option(f"{source_type}-{source_system}")


class ListHandler(logging.Handler):
    def __init__(self):
        super().__init__()
        self.records = []

    def emit(self, record):
        self.records.append((record.levelname, record.getMessage()))


checks, details = {}, {}

rows = [r for r in dif.source_system_init(spark, catalog_name, source_type, source_system, "%", "%") if r.target_table == table]
assert len(rows) == 1, f"expected one config row for {table}, found {len(rows)}"
row = rows[0]
name = f"{row.target_catalog}.{row.target_schema}.{row.target_table}"
assert not spark.catalog.tableExists(name), f"{name} must not exist before the test"
pcs = (row.post_creation_sql or "").strip()
assert name.lower() in pcs.lower(), f"post_creation_sql does not name {name}: {pcs}"

query = row.source_table_metadata_query
checks["query_is_restored_text"] = hashlib.md5(query.encode("utf-8")).hexdigest() == expected_md5
checks["query_has_144_quotes"] = query.count("'") == 144

lg = logging.getLogger("dif_metadata_query_check")
lg.setLevel(logging.INFO)
lg.propagate = False
handler = ListHandler()
lg.handlers = [handler]

# ---------------------------------------------------------------- the metadata query on HANA
df_src = dif.load_source_table_columns(spark, jdbc_options, row, lg)
checks["query_ran_on_hana"] = df_src is not None
src = [r.asDict() for r in df_src.orderBy("src_column_position").collect()] if df_src is not None else []
expected_cols = {"src_column_name", "src_column_position", "src_data_type", "src_null_status", "src_pk_column_name",
                 "src_pk_column_position", "tgt_data_type", "tgt_null_status", "src_column_comment"}
checks["query_returns_expected_columns"] = df_src is not None and expected_cols.issubset(set(df_src.columns))
checks["one_row_per_source_column"] = len(src) > 0 and len({r["src_column_name"] for r in src}) == len(src)

known_types = {"string", "bigint", "binary", "boolean", "date", "double", "int", "float", "timestamp", "smallint", "tinyint"}
bad_types = [(r["src_column_name"], r["src_data_type"], r["tgt_data_type"]) for r in src
             if not (r["tgt_data_type"] in known_types or re.fullmatch(r"decimal\(\d+,\d+\)", r["tgt_data_type"] or ""))]
checks["all_tgt_data_types_valid"] = len(src) > 0 and not bad_types
checks["src_null_status_values"] = all(r["src_null_status"] in ("NOT NULL", "NULL") for r in src)
checks["tgt_null_status_values"] = all((r["tgt_null_status"] or "") in ("NOT NULL", "") for r in src)
checks["tgt_null_status_matches_src"] = all((r["tgt_null_status"] or "") == ("NOT NULL" if r["src_null_status"] == "NOT NULL" else "")
                                            for r in src)

src_pk = [r["src_pk_column_name"] for r in sorted((r for r in src if r["src_pk_column_name"]), key=lambda r: r["src_pk_column_position"])]
expected_pk = [c.strip().strip("`") for c in re.search(r"primary\s+key\s*\(([^)]*)\)", pcs, re.I).group(1).split(",")]
checks["source_pk_found"] = len(src_pk) > 0
checks["source_pk_matches_post_creation_sql"] = [c.upper() for c in src_pk] == [c.upper() for c in expected_pk]
checks["comments_found"] = sum(1 for r in src if (r["src_column_comment"] or "").strip()) > 0

# ---------------------------------------------------------------- table creation
created = dif.check_and_create_target_table(spark, jdbc_options, row, df_src, dif.init_sync_rec(row), lg)
checks["table_created"] = created == "Yes" and spark.catalog.tableExists(name)

fields = spark.table(name).schema.fields if spark.catalog.tableExists(name) else []
computed = [c["tgt_column"] for c in json.loads(row.computed_column)] if (row.computed_column or "").strip() else []
audit = [a["tgt_column"] for a in json.loads(row.audit_columns)]
checks["columns_in_order"] = [f.name for f in fields] == [r["src_column_name"] for r in src] + computed + audit
by_name = {f.name: f for f in fields}
type_diffs = [(r["src_column_name"], r["tgt_data_type"], by_name[r["src_column_name"]].dataType.simpleString())
              for r in src if r["src_column_name"] in by_name
              and by_name[r["src_column_name"]].dataType.simpleString() != r["tgt_data_type"]]
null_diffs = [r["src_column_name"] for r in src if r["src_column_name"] in by_name
              and by_name[r["src_column_name"]].nullable != (r["tgt_null_status"] != "NOT NULL")]
comment_diffs = [(r["src_column_name"], r["src_column_comment"], by_name[r["src_column_name"]].metadata.get("comment"))
                 for r in src if r["src_column_name"] in by_name
                 and (r["src_column_comment"] or "") != (by_name[r["src_column_name"]].metadata.get("comment") or "")]
checks["types_match_query"] = bool(fields) and not type_diffs
checks["nullability_matches_query"] = bool(fields) and not null_diffs
checks["comments_match_query"] = bool(fields) and not comment_diffs

pk_cols = [r[0] for r in spark.sql(f"""
    SELECT kcu.column_name FROM {row.target_catalog}.information_schema.table_constraints tc
    JOIN {row.target_catalog}.information_schema.key_column_usage kcu
      ON tc.constraint_name = kcu.constraint_name AND tc.table_schema = kcu.table_schema AND tc.table_name = kcu.table_name
    WHERE tc.constraint_type = 'PRIMARY KEY' AND tc.table_schema = '{row.target_schema}' AND tc.table_name = '{row.target_table}'
    ORDER BY kcu.ordinal_position""").collect()]
checks["target_pk_matches_post_creation_sql"] = [c.upper() for c in pk_cols] == [c.upper() for c in expected_pk]
checks["post_creation_sql_logged_as_applied"] = any(lvl == "INFO" and "post_creation_sql applied" in m for lvl, m in handler.records)
checks["no_rows_loaded"] = spark.table(name).count() == 0 if fields else False
errors = [m for lvl, m in handler.records if lvl == "ERROR"]
checks["no_error_logged"] = not errors

# ---------------------------------------------------------------- informational: version 2 Dev table
try:
    v2 = {f.name.upper(): f.dataType.simpleString() for f in spark.table(v2_table).schema.fields}
    v3 = {r["src_column_name"].upper(): r["tgt_data_type"] for r in src}
    details["v2_compare"] = {
        "v2_table": v2_table,
        "only_in_v3_query": sorted(set(v3) - set(v2)),
        "only_in_v2_table": sorted(c for c in set(v2) - set(v3) if c.upper() not in {a.upper() for a in audit + computed}),
        "type_differences": sorted((c, v2[c], v3[c]) for c in set(v2) & set(v3) if v2[c] != v3[c]),
    }
except Exception as err:
    details["v2_compare"] = f"not read: {err}"

hana_types = {}
for r in src:
    hana_types.setdefault(r["src_data_type"], set()).add(r["tgt_data_type"])
details.update({
    "table": name, "source_columns": len(src), "source_pk": src_pk, "target_pk": pk_cols, "expected_pk": expected_pk,
    "hana_to_spark_types": {k: sorted(v) for k, v in sorted(hana_types.items())},
    "not_null_columns": sum(1 for r in src if r["tgt_null_status"] == "NOT NULL"),
    "bad_types": bad_types[:20], "type_diffs": type_diffs[:20], "null_diffs": null_diffs[:20],
    "comment_diffs": comment_diffs[:20], "operations": [(h["version"], h["operation"]) for h in
                                                        spark.sql(f"DESCRIBE HISTORY {name}").orderBy("version").collect()] if fields else [],
    "errors": errors[:10],
})

result = {"passed": all(checks.values()), "checks": checks, "details": details}
print(json.dumps(result, indent=2, default=str))
if not result["passed"]:
    raise AssertionError(json.dumps(result, default=str))
dbutils.notebook.exit(json.dumps(result, default=str))

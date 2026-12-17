# Databricks notebook source
# Dev test for fix-plan item 2.4: the paged source read is ordered by the target primary key when the source
# has none. Read-only: nothing is written to Databricks; HANA gets small SELECTs only.
#
# For widget table (default acdoca; HANA has no primary key, the target key comes from post_creation_sql):
#   - builds the real column map as load_data_from_source_system does
#   - build_read_order_by returns the target key order and logs it
#   - reads two pages (LIMIT page_size OFFSET 0 and page_size) with the same query shape sync_table_data uses
#     (select list, WHERE clause from build_where_clause_for_sync, ORDER BY, LIMIT/OFFSET). To keep the HANA
#     cost small the WHERE clause uses a recent stored timestamp: the source max(TIMESTAMP) moved back by
#     window_minutes (widened up to 7 days until there are at least 2 pages of rows)
#   - checks: HANA accepts the query; each page is in key order; page 2 starts after page 1 ends (no overlap);
#     keys are unique across both pages
# For widget source_key_table (default tj30, which has a source key): build_read_order_by uses the source key.
# Requires the HANA JDBC driver (ngdbc.jar) on the cluster.

import json, logging, os, sys

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
deploy_root = "/Workspace" + os.path.dirname(os.path.dirname(notebook_path))
if deploy_root not in sys.path:
    sys.path.insert(0, deploy_root)

dbutils.widgets.text("catalog_name", "bi_test.db_jobctl")
dbutils.widgets.text("source_type", "saphana")
dbutils.widgets.text("source_system", "s4p")
dbutils.widgets.text("table", "acdoca")
dbutils.widgets.text("source_key_table", "tj30")
dbutils.widgets.text("page_size", "500")
dbutils.widgets.text("window_minutes", "60")

# COMMAND ----------

import sap_databricks_sync_sdk.src.dataIngestionFramework as dif

catalog_name = dbutils.widgets.get("catalog_name")
source_type = dbutils.widgets.get("source_type")
source_system = dbutils.widgets.get("source_system")
table = dbutils.widgets.get("table")
source_key_table = dbutils.widgets.get("source_key_table")
page_size = int(dbutils.widgets.get("page_size"))
window_minutes = int(dbutils.widgets.get("window_minutes"))
jdbc_options = dif.get_source_system_option(f"{source_type}-{source_system}")


class ListHandler(logging.Handler):
    def __init__(self):
        super().__init__()
        self.records = []

    def emit(self, record):
        self.records.append((record.levelname, record.getMessage()))


lg = logging.getLogger("dif_item2_4")
lg.setLevel(logging.INFO)
lg.propagate = False
handler = ListHandler()
lg.handlers = [handler]

config = {r.target_table: r for r in dif.source_system_init(spark, catalog_name, source_type, source_system, "%", "%")}
checks, details = {}, {}


def column_map(row):
    # same steps as load_data_from_source_system, without creating anything
    df_src = dif.load_source_table_columns(spark, jdbc_options, row, lg)
    df_tgt = dif.load_target_table_columns(spark, row, lg)
    audit = json.loads(row.audit_columns)
    df_audit = spark.createDataFrame([(a["tgt_column"], a["dml_action"]) for a in audit], "tgt_column string, dml_action string")
    df_tgt = df_tgt.join(df_audit, df_tgt["tgt_column_name"] == df_audit["tgt_column"], "left").drop(df_audit["tgt_column"])
    return dif.build_column_map(row, df_src, df_tgt, lg)


# ---------------------------------------------------------------- table without a source key (acdoca)
row = config[table]
name = f"{row.target_catalog}.{row.target_schema}.{row.target_table}"
cmap = column_map(row)
src_pk = dif.get_src_pkey_columns_as_list(cmap, "src", "asc", '"', "No")
tgt_pk = dif.get_tgt_pkey_column_names(cmap)
order_by = dif.build_read_order_by(cmap, name, lg)
expected_order_by = "order by " + ", ".join(f'src."{c}"' for c in tgt_pk)
checks["source_has_no_key"] = src_pk == ""
checks["target_key_present"] = len(tgt_pk) > 0
checks["order_by_uses_target_key"] = len(tgt_pk) > 0 and order_by == expected_order_by
checks["target_key_order_logged"] = any(lvl == "INFO" and "ordered by its primary key" in m for lvl, m in handler.records)

# recent window, as an incremental sync with a stored timestamp would read
sync_rec = dif.init_sync_rec(row)
assert dif.get_source_table_timestamp(spark, jdbc_options, row, sync_rec, lg), "source timestamp read failed"
source_max = sync_rec["source_timestamp1"]
select_list = dif.get_src_columns_as_list(cmap, "src")
add_columns = dif.get_src_additional_columns_as_list(cmap, "", "asc", "", "Yes")
if add_columns.strip():
    select_list += ", " + add_columns.strip()
table_ref = f'{row.source_schema}."{row.source_table}"'
for minutes in [window_minutes, 24 * 60, 7 * 24 * 60]:
    sync_rec["adjusted_target_timestamp1"] = dif.adjust_timestamp_value(str(source_max), minutes)
    sync_rec["adjusted_target_timestamp2"] = None
    where_clause = dif.build_where_clause_for_sync(row, sync_rec, lg)
    count = dif.exec_query(spark, jdbc_options, f"select count(*) from {table_ref} as src {where_clause}", lg,
                           raise_on_error=True).collect()[0][0]
    if count >= 2 * page_size:
        break
details["window"] = {"source_max": source_max, "minutes": minutes, "where_clause": where_clause, "rows_in_window": count}
checks["window_has_two_pages"] = count >= 2 * page_size

key_cols = tgt_pk
pages = []
for offset in (0, page_size):
    query = (f"select {select_list} from {table_ref} as src {where_clause} {order_by} "
             f"limit {page_size} offset {offset} ")
    df = dif.exec_query(spark, jdbc_options, query, lg, raise_on_error=True)
    pages.append([tuple(r[c] for c in key_cols) for r in df.select(*key_cols).collect()])
details["query_page_2"] = query[:200] + " ... " + query[-200:]
checks["page_1_full"] = len(pages[0]) == page_size
checks["page_2_not_empty"] = len(pages[1]) > 0
checks["page_1_in_key_order"] = pages[0] == sorted(pages[0])
checks["page_2_in_key_order"] = pages[1] == sorted(pages[1])
checks["page_2_starts_after_page_1"] = bool(pages[0] and pages[1]) and pages[1][0] > pages[0][-1]
checks["keys_unique_across_pages"] = len(set(pages[0] + pages[1])) == len(pages[0]) + len(pages[1])
details["page_bounds"] = {"page_1": [pages[0][0], pages[0][-1]] if pages[0] else None,
                          "page_2": [pages[1][0], pages[1][-1]] if pages[1] else None}
details[table] = {"target_key": tgt_pk, "order_by": order_by}

# ---------------------------------------------------------------- table with a source key (tj30)
row2 = config[source_key_table]
cmap2 = column_map(row2)
src_pk2 = dif.get_src_pkey_columns_as_list(cmap2, "src", "asc", '"', "No")
order_by2 = dif.build_read_order_by(cmap2, f"{row2.target_catalog}.{row2.target_schema}.{row2.target_table}", lg)
checks[f"{source_key_table}_uses_source_key"] = src_pk2 != "" and order_by2 == f"order by {src_pk2}"
details[source_key_table] = {"order_by": order_by2}

errors = [m[:300] for lvl, m in handler.records if lvl == "ERROR"]
checks["no_error_logged"] = not errors
details["errors"] = errors[:10]
details["log"] = [f"{lvl}: {m[:200]}" for lvl, m in handler.records if "primary key" in m]

result = {"passed": all(checks.values()), "checks": checks, "details": details}
print(json.dumps(result, indent=2, default=str))
if not result["passed"]:
    raise AssertionError(json.dumps(result, default=str))
dbutils.notebook.exit(json.dumps(result, default=str))

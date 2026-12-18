# Databricks notebook source
# Integration tests for fix-plan items 2.1, 3.2, 3.3 and 4.3 on real loads from HANA.
# Runs sync_sap_data_to_raw `runs` times for one category, optionally limited to some tables (widget `tables`,
# comma-separated target_table names; empty = all tables in the category). No config rows are changed.
# This LOADS DATA into the selected target tables. Requires the HANA JDBC driver (ngdbc.jar) on the cluster.
#
# Checks per run: run returned True; each table completed; housekeeping (OPTIMIZE/VACUUM) logged after the
# table's writes and before "Sync completed"; clustering matches the config; from the second run on, no
# CLUSTER BY operation; after de-dup no key in the whole table keeps an older copy (fix plan 2.5).

import glob, json, os, sys

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
deploy_root = "/Workspace" + os.path.dirname(os.path.dirname(notebook_path))
if deploy_root not in sys.path:
    sys.path.insert(0, deploy_root)

dbutils.widgets.text("catalog_name", "bi_test.db_jobctl")
dbutils.widgets.text("source_type", "saphana")
dbutils.widgets.text("source_system", "s4p")
dbutils.widgets.text("data_sync_category", "MISC")
dbutils.widgets.text("data_sync_frequency", "IntraDaily")
dbutils.widgets.text("tables", "")
dbutils.widgets.text("runs", "2")

# COMMAND ----------

import sap_databricks_sync_sdk.src.dataIngestionFramework as dif

catalog_name = dbutils.widgets.get("catalog_name")
source_type = dbutils.widgets.get("source_type")
source_system = dbutils.widgets.get("source_system")
category = dbutils.widgets.get("data_sync_category")
frequency = dbutils.widgets.get("data_sync_frequency")
only_tables = [t.strip() for t in dbutils.widgets.get("tables").split(",") if t.strip()]
runs = int(dbutils.widgets.get("runs"))

real_source_system_init = dif.source_system_init
def limited_source_system_init(*args, **kwargs):
    rows = real_source_system_init(*args, **kwargs)
    return [r for r in rows if not only_tables or r.target_table in only_tables]
dif.source_system_init = limited_source_system_init

config_rows = dif.source_system_init(spark, catalog_name, source_type, source_system, category, frequency)
assert config_rows, f"no tables for category {category} and tables {only_tables}"

log_dir = f"/dbfs/tmp/{source_type}_{source_system}"
prefix = f"{source_system}_to_databricks_{category}_{frequency}"

def table_name(r):
    return f"{r.target_catalog}.{r.target_schema}.{r.target_table}"

def last_version(name):
    return spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").first()["version"]

def history_since(name, version):
    return [(h["version"], h["operation"]) for h in
            spark.sql(f"DESCRIBE HISTORY {name}").filter(f"version > {version}").orderBy("version").collect()]

def pk_and_ts(r):
    pk = [x[0] for x in spark.sql(f"""
        SELECT kcu.column_name FROM {r.target_catalog}.information_schema.table_constraints tc
        JOIN {r.target_catalog}.information_schema.key_column_usage kcu
          ON tc.constraint_name = kcu.constraint_name AND tc.table_schema = kcu.table_schema AND tc.table_name = kcu.table_name
        WHERE tc.constraint_type = 'PRIMARY KEY' AND tc.table_schema = '{r.target_schema}' AND tc.table_name = '{r.target_table}'
        ORDER BY kcu.ordinal_position""").collect()]
    audit = json.loads(r.audit_columns)
    ts = next((a["tgt_column"] for a in audit if "insert" in a.get("dml_action", "")), None)
    return pk, ts

results = []
for run_no in range(1, runs + 1):
    start_versions = {table_name(r): last_version(table_name(r)) for r in config_rows}
    before_logs = set(glob.glob(f"{log_dir}/{prefix}_*.log"))
    status = dif.sync_sap_data_to_raw(spark, catalog_name, source_type, source_system, category, frequency)

    logs = sorted(glob.glob(f"{log_dir}/{prefix}_*.log"), key=os.path.getmtime)
    log_path = logs[-1]
    log_lines = open(log_path, encoding="utf-8").read().splitlines()
    parsed = {row["Target Table"]: row for row in dif.parse_sync_log(log_path, format_output=False).to_dict(orient="records")}

    run_checks = {"run_returned_true": status is True}
    tables_out = []
    for r in config_rows:
        name = table_name(r)
        hist = history_since(name, start_versions[name])
        ops = [op for _, op in hist]
        mode, columns = dif.parse_liquid_cluster_expression(r.liquid_cluster_expression)
        auto, current_cols = dif.get_table_clustering(spark, name)

        def line_no(text, after=-1):
            return next((i for i, line in enumerate(log_lines) if i > after and text in line), None)
        started_line = line_no(f"Sync started for table: {name}")
        summary_line = line_no("Sync Summary:", started_line if started_line is not None else -1)
        optimize_line = line_no(f"OPTIMIZE for {name} completed")
        vacuum_line = line_no(f"VACUUM for {name} completed")
        completed_line = line_no(f"Sync completed for table: {name}")

        pk, ts = pk_and_ts(r)
        dup_keys = None
        if pk and ts:
            # fix plan 2.5: de-dup checks the whole table, so no key anywhere in it may keep an older copy
            # (copies sharing the newest timestamp are ties and are kept on purpose).
            # 2.6: grouped by an expression of the key, not the key columns: the primary key is RELY, and
            # Databricks removes "GROUP BY <key> HAVING count(*) > 1" for it (this check returned 0 on bseg while
            # 6,380,728 older copies existed). The de-dup itself uses window functions.
            key_expr = "concat_ws(chr(0), " + ", ".join(f"cast(`{c}` AS string)" for c in pk) + ")"
            dup_keys = spark.sql(f"""
                SELECT count(*) FROM (
                    SELECT {key_expr} AS k FROM {name}
                    GROUP BY {key_expr} HAVING count(*) > 1 AND min(`{ts}`) < max(`{ts}`))""").first()[0]

        t_checks = {
            "completed": parsed.get(name, {}).get("Sync Status") == "completed",
            # Sync Summary is logged at the end of the load (after writes, de-dup and post-sync SQL)
            "housekeeping_after_load_before_completed": None not in (started_line, summary_line, optimize_line, vacuum_line, completed_line)
                                                         and started_line < summary_line < optimize_line < vacuum_line < completed_line,
            # D6: no expression ("none") means automatic clustering, like "_AUTO_"
            "clustering_matches_config": (mode in ("none", "auto") and auto) or
                                         (mode == "columns" and not auto and [c.lower() for c in current_cols] == [c.lower() for c in columns]),
            "no_cluster_change_after_first_run": run_no == 1 or "CLUSTER BY" not in ops,
            "no_older_copies_in_table": dup_keys in (None, 0),
        }
        run_checks.update({f"{r.target_table}.{k}": v for k, v in t_checks.items()})
        tables_out.append({"table": name, "operations": ops, "clusterByAuto": auto, "clusteringColumns": current_cols,
                           "pk": pk, "keys_with_older_copies": dup_keys,
                           "summary": {k: parsed.get(name, {}).get(k) for k in
                                       ("Sync Status", "Error", "Load Type", "Records Inserted", "Deduplicated Rows",
                                        "Optimize Time (min)", "Vacuum Time (min)", "Dedup Time (min)")}})
    results.append({"run": run_no, "log_path": log_path, "passed": all(run_checks.values()), "checks": run_checks, "tables": tables_out})

# COMMAND ----------

result = {"passed": all(r["passed"] for r in results), "category": category, "tables": only_tables or "all", "runs": results}
print(json.dumps(result, indent=2, default=str))
if not result["passed"]:
    raise AssertionError(json.dumps(result, default=str))
dbutils.notebook.exit(json.dumps(result, default=str))

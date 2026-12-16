# Databricks notebook source
# Smoke test for the deployed version3 code. Read-only: it writes no tables.
# Checks: the module imports from this deployment, the config tables are readable,
# the secret scope has the expected keys, and HANA is reachable over JDBC.
# Requires the HANA JDBC driver (ngdbc.jar) on the cluster.

import json, os, sys

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
deploy_root = "/Workspace" + os.path.dirname(os.path.dirname(notebook_path))
if deploy_root not in sys.path:
    sys.path.insert(0, deploy_root)

dbutils.widgets.text("catalog_name", "bi_test.db_jobctl")
dbutils.widgets.text("source_type", "saphana")
dbutils.widgets.text("source_system", "s4p")

# COMMAND ----------

import sap_databricks_sync_sdk.src.dataIngestionFramework as dif

result = {"deploy_root": deploy_root, "module_file": dif.__file__, "checks": {}}
checks = result["checks"]

catalog_name = dbutils.widgets.get("catalog_name")
source_type = dbutils.widgets.get("source_type")
source_system = dbutils.widgets.get("source_system")

checks["module_from_deployment"] = dif.__file__.startswith(deploy_root)

# Config tables
rows = dif.source_system_init(spark, catalog_name, source_type, source_system, "%", "%")
checks["config_tables"] = [r.target_table for r in rows]

# Secret scope: key names only, never values
scope_name = f"{source_type}-{source_system}"
keys = sorted(s.key for s in dbutils.secrets.list(scope_name))
checks["secret_keys"] = keys

# HANA connectivity
try:
    jdbc_options = dif.get_source_system_option(scope_name)
    df = dif.exec_query(spark, jdbc_options, "select 1 as ok from dummy", None)
    checks["hana_select_1"] = df.collect()[0][0] == 1 if df is not None else False
except Exception as err:
    checks["hana_select_1"] = f"error: {type(err).__name__}: {err}"[:500]

print(json.dumps(result, indent=2, default=str))
dbutils.notebook.exit(json.dumps(result, default=str))

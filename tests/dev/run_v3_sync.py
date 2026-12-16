# Databricks notebook source
# Test runner for the deployed version3 code. Runs the real entry-point notebook
# (sap2databricks_raw_layer_main) against the Dev config. This LOADS DATA into the
# target tables configured in <catalog_name>.source_system.
# Requires the HANA JDBC driver (ngdbc.jar) on the cluster.

import os, sys

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
deploy_root = "/Workspace" + os.path.dirname(os.path.dirname(notebook_path))
if deploy_root not in sys.path:
    sys.path.insert(0, deploy_root)

# Widgets read by sap2databricks_raw_layer_main. Job parameters override these defaults.
dbutils.widgets.text("catalog_name", "bi_test.db_jobctl")
dbutils.widgets.text("source_type", "saphana")
dbutils.widgets.text("source_system", "s4p")
dbutils.widgets.text("data_sync_category", "MISC")
dbutils.widgets.text("data_sync_frequency", "IntraDaily")

print(f"deploy_root={deploy_root}")
for name in ["catalog_name", "source_type", "source_system", "data_sync_category", "data_sync_frequency"]:
    print(f"{name}={dbutils.widgets.get(name)}")

# COMMAND ----------

# MAGIC %run ../sap_databricks_sync_sdk/src/sap2databricks_raw_layer_main

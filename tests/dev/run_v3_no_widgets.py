# Databricks notebook source
# Fix-plan item 5.11 (decision D8): runs the real entry-point notebook with NO job parameters (widgets).
# Expected result: the task FAILS with "Missing job parameters (widgets): catalog_name, source_type, source_system,
# data_sync_category, data_sync_frequency. ..." and no table is synced. Check the run output's error message.

import os, sys

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
deploy_root = "/Workspace" + os.path.dirname(os.path.dirname(notebook_path))
if deploy_root not in sys.path:
    sys.path.insert(0, deploy_root)
print(f"deploy_root={deploy_root}; no widgets defined")

# COMMAND ----------

# MAGIC %run ../sap_databricks_sync_sdk/src/sap2databricks_raw_layer_main

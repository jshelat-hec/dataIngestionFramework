# Databricks notebook source
from sap_databricks_sync_sdk.src.dataIngestionFramework import *

## main starts here

g_dif_spark = SparkSession.builder.getOrCreate()
g_dif_spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
# Disable the retention duration check
g_dif_spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")

# Job parameters (widgets). All five are required: a missing or empty one fails the run instead of falling
# back to defaults (fix plan 5.11, decision D8). Values are checked further in sync_sap_data_to_raw (5.10).
g_widget_names = ["catalog_name", "source_type", "source_system", "data_sync_category", "data_sync_frequency"]
g_widget_values, g_missing_widgets = {}, []
for g_name in g_widget_names:
    try:
        g_widget_values[g_name] = dbutils.widgets.get(g_name)
    except Exception:
        g_widget_values[g_name] = None
    if g_widget_values[g_name] is None or not str(g_widget_values[g_name]).strip():
        g_missing_widgets.append(g_name)
if g_missing_widgets:
    raise RuntimeError(f"Missing job parameters (widgets): {', '.join(g_missing_widgets)}. "
                       f"Set all of {', '.join(g_widget_names)}; no tables were synced.")
g_catalog_name = g_widget_values["catalog_name"]
g_source_type = g_widget_values["source_type"]
g_source_system = g_widget_values["source_system"]
g_data_sync_category = g_widget_values["data_sync_category"]
g_data_sync_frequency = g_widget_values["data_sync_frequency"]

g_dif_spark.conf.set(key="spark.sql.execution.arrow.pyspark.enabled", value="true")
status = sync_sap_data_to_raw(g_dif_spark, g_catalog_name, g_source_type, g_source_system, g_data_sync_category, g_data_sync_frequency)

# Fail the notebook (and the job task) when any table failed or the run could not start.
# All tables are still attempted; see the log file and the printed summary for details.
if not status:
    raise RuntimeError(f"Data sync failed for SourceType: {g_source_type}, SourceSystem: {g_source_system}, "
                       f"Category: {g_data_sync_category}, Frequency: {g_data_sync_frequency}. "
                       f"One or more tables failed, or the run could not start; see the log for details.")
print("Data sync completed: all tables synced.")

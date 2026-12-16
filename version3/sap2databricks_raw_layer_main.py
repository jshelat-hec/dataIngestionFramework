# Databricks notebook source
from sap_databricks_sync_sdk.src.dataIngestionFramework import *

## main starts here

g_dif_spark = SparkSession.builder.getOrCreate()
g_dif_spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
# Disable the retention duration check
g_dif_spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")

try:
    g_catalog_name = dbutils.widgets.get("catalog_name")
    g_source_type = dbutils.widgets.get("source_type")
    g_source_system = dbutils.widgets.get("source_system")
    g_data_sync_category = dbutils.widgets.get("data_sync_category")
    g_data_sync_frequency = dbutils.widgets.get("data_sync_frequency")
except Exception as err_text:
    print(f"{err_text}")
    g_catalog_name = "bi_test.db_jobctl"
    g_source_type = 'saphana'
    g_source_system = 's4p'
    g_data_sync_category = '%'
    g_data_sync_frequency = 'IntraDaily'

g_dif_spark.conf.set(key="spark.sql.execution.arrow.pyspark.enabled", value="true")
status = sync_sap_data_to_raw(g_dif_spark, g_catalog_name, g_source_type, g_source_system, g_data_sync_category, g_data_sync_frequency)

# Fail the notebook (and the job task) when any table failed or the run could not start.
# All tables are still attempted; see the log file and the printed summary for details.
if not status:
    raise RuntimeError(f"Data sync failed for SourceType: {g_source_type}, SourceSystem: {g_source_system}, "
                       f"Category: {g_data_sync_category}, Frequency: {g_data_sync_frequency}. "
                       f"One or more tables failed, or the run could not start; see the log for details.")
print("Data sync completed: all tables synced.")

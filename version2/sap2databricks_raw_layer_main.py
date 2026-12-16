# Databricks notebook source
from sap_databricks_sync_sdk.src.dataIngestionFramework import *

## main starts here

dif_spark = SparkSession.builder.getOrCreate()
dif_spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
# Disable the retention duration check
dif_spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")

try:
    catalog_name = dbutils.widgets.get("catalog_name")
    source_type = dbutils.widgets.get("source_type")
    source_system = dbutils.widgets.get("source_system")
    data_sync_category = dbutils.widgets.get("data_sync_category")
    data_sync_frequency = dbutils.widgets.get("data_sync_frequency")
except Exception as err_text:
    print(f"{err_text}")
    catalog_name = 'dev_data_ingestion_framework'
    source_type = 'saphana'
    source_system = 's4p'
    data_sync_category = 'Prod Workload'
    data_sync_frequency = 'IntraDaily'

# Optional: tables to load at once within a sync_order group. Read separately so jobs
# that do not pass it keep their other parameters and run one table at a time.
try:
    max_parallel_tables = max(1, int(dbutils.widgets.get("max_parallel_tables")))
except Exception:
    max_parallel_tables = 1

dif_spark.conf.set(key="spark.sql.execution.arrow.pyspark.enabled", value="true")
status = sync_sap_data_to_raw(dif_spark, catalog_name, source_type, source_system, data_sync_category, data_sync_frequency,
                              max_parallel_tables)
exit(status)

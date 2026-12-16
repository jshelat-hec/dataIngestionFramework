## main start here
g_dif_spark = SparkSession.builder.getOrCreate()
g_dif_spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")

p_catalog_name = 'prod_data_ingestion_framework'
p_source_type = 'saphana'
p_source_system = 's4p'
p_data_sync_category = '%'
p_data_sync_frequency = '%'

g_mount_point = '/tmp'

g_scope_name = f"{p_source_type}-{p_source_system}"
g_log_dir = f"/dbfs{g_mount_point}/{p_source_type}_{p_source_system}"
g_logfile_prefix = f"{p_source_system}_to_databricks"
g_file_date = datetime.now().strftime("%Y_%m_%d_%H_%M")
g_log_filename = f"{g_logfile_prefix}_{g_file_date}.log"
g_fq_log_filename = f"{g_log_dir}/{g_logfile_prefix}_{g_file_date}.log"
g_s3logfilename = f"{p_source_type}_{p_source_system}/{g_log_filename}"
g_lg, g_file_handler = setup_logging('INFO', g_logfile_prefix, g_log_dir, g_fq_log_filename)

jdbc_options = get_source_system_option(g_scope_name)
df_sync_collection = source_system_init(g_dif_spark, p_catalog_name, p_source_type, p_source_system, p_data_sync_category, p_data_sync_frequency)
g_lg.info(f"Loading primary key data for SourceType: {p_source_type}, SourceSystem: {p_source_system} started")

# Run processing in parallel using threads
with ThreadPoolExecutor(max_workers=4) as executor:
    executor.map(partial(process_table, dif_spark=g_dif_spark, lg=g_lg), df_sync_collection)

g_lg.info(f"Loading primary key data for SourceType: {p_source_type}, SourceSystem: {p_source_system} completed")
g_file_handler.close()
upload_logfile_to_s3(g_file_handler.baseFilename, df_sync_collection[0].s3bucket_log_path, g_s3logfilename)
g_lg.removeHandler(g_file_handler)
import logging, re, json, os, boto3
from functools import partial
from typing import Optional
from databricks.sdk.runtime import dbutils
from delta.tables import DeltaTable
from datetime import datetime
from pyspark.sql import Row, functions as func, DataFrame, SparkSession
from pyspark.sql.window import Window
from concurrent.futures import ThreadPoolExecutor
from pyspark.sql.utils import AnalysisException


def replace_special_character(special_character_spec: str, df: DataFrame, column_name: str) -> DataFrame:
    """
    Replaces special characters in a specified column of a Spark DataFrame.

    Args:
        special_character_spec (str): JSON string representing 'find' and 'replace' keys.
        df (DataFrame): Input Spark DataFrame.
        column_name (str): Column in which special characters should be replaced.

    Returns:
        DataFrame: Transformed DataFrame with special characters replaced.
    """
    special_characters = json.loads(special_character_spec)
    for spl_char in special_characters:
        df = df.withColumn(column_name,
                           func.regexp_replace(func.col(column_name), spl_char['find'], spl_char['replace']))
    return df


def setup_logging(logtype: str, logfile_prefix: str, log_dir: str, fq_log_filename: str) -> tuple[
    logging.Logger, logging.FileHandler]:
    """
    Sets up logging for a Databricks pipeline.

    Args:
        logtype (str): Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL).
        logfile_prefix (str): Prefix for the log file name.
        log_dir (str): directory of log file.
        fq_log_filename (str): fully qualified log file name.

    Returns:
        tuple: Logger instance and FileHandler.
    """

    # Validate log level
    valid_logtypes = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
    if logtype not in valid_logtypes:
        raise ValueError(f"Invalid logtype: {logtype}. Valid options: {valid_logtypes}.")

    if os.path.exists(fq_log_filename):
        os.remove(fq_log_filename)

    # Ensure log directory exists
    os.makedirs(log_dir, exist_ok=True)

    # Set up logger
    logger_name = f"{logfile_prefix}"
    logger = logging.getLogger(logger_name)

    # Prevent duplicate handlers
    if not logger.handlers:
        logger.setLevel(getattr(logging, logtype))
        logger.propagate = False

        # Create file handler
        file_handler = logging.FileHandler(fq_log_filename, mode='a')
        formatter = logging.Formatter(
            'Datetime: %(asctime)s | Level: %(levelname)s | Function: %(funcName)s | Line#: %(lineno)d | Message: %(message)s'
        )
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)
    else:
        file_handler = logger.handlers[0]  # Retrieve existing handler
        print(f"Logger {logger_name} already has a handler. File handler {file_handler}, Logging to {fq_log_filename}.")
    return logger, file_handler


def source_system_init(dif_spark: SparkSession, catalog_name: str, source_type: str, source_system: str,
                       data_sync_category: str, data_sync_frequency: str) -> Optional[list[Row]]:
    """
    Retrieves configuration details for a source system from the metadata catalog.

    Args:
        dif_spark (SparkSession): Active Spark session.
        catalog_name (str): Name of the catalog.
        source_type (str): Type of the source system (e.g., "RDBMS", "API").
        source_system (str): Specific source system name.
        data_sync_category (str): Sync category filter.
        data_sync_frequency (str): Sync frequency filter.

    Returns:
        Optional[List[Row]]: List of Rows if data exists, otherwise None.
    """
    try:
        query = f"select s.source_type, s.target_catalog, s.target_schema, s.audit_columns, s.special_character_substitution, s.s3bucket_log_path, t.* from {catalog_name}.config.{source_type}_source_table as t inner join {catalog_name}.config.source_system as s on t.source_system = s.source_system where s.source_type = '{source_type}' and s.source_system = '{source_system}' and  ifnull(t.data_sync_category, '%') like '{data_sync_category}' and ifnull(t.data_sync_frequency, '%') like '{data_sync_frequency}' and t.suspend_sync = false and ifnull(load_type, '') != 'wipeNload' and ifnull(cast(exclude_deletions as int), 0) = 0 order by t.sync_order, t.target_table"
        df = dif_spark.sql(query)
        rows = df.collect()
        return rows if rows else None  # Return None if empty
    except Exception as err_text:
        print(f"{err_text}")
        return None


def get_source_system_option(scope_name):
    if scope_name == "snowflake":
        return {
            "sfAccountName": dbutils.secrets.get(scope=scope_name, key="account_name"),
            "sfURL": dbutils.secrets.get(scope=scope_name, key="account"),
            "sfUser": dbutils.secrets.get(scope=scope_name, key="user"),
            "sfPassword": dbutils.secrets.get(scope=scope_name, key="password"),
            "sfDatabase": dbutils.secrets.get(scope=scope_name, key="database"),
            "sfSchema": dbutils.secrets.get(scope=scope_name, key="schema"),
            "sfWarehouse": dbutils.secrets.get(scope=scope_name, key="warehouse"),
            "sfSSL": "on"
        }
    else:
        return {
            "user": dbutils.secrets.get(scope=scope_name, key="user"),
            "password": dbutils.secrets.get(scope=scope_name, key="password"),
            "url": dbutils.secrets.get(scope=scope_name, key="jdbc_url"),
            "driver": dbutils.secrets.get(scope=scope_name, key="jdbc_driver_class")
        }


def load_source_table_columns(dif_spark: SparkSession, p_jdbc_options: dict, df_tbl2sync: Row) -> Optional[DataFrame]:
    """
    Loads column metadata from the source table via JDBC.

    Args:
        dif_spark (SparkSession): Active Spark session.
        p_jdbc_options (dict): JDBC connection options.
        df_tbl2sync (Row): Metadata row containing source table details.

    Returns:
        Optional[DataFrame]: Spark DataFrame with column metadata or None if no columns found.
    """
    query = f"""select c.column_name as "src_column_name", c.position as "src_column_position", c.data_type_name "src_data_type", cast(case when c.is_nullable = 'FALSE' then 'NOT NULL' else 'NULL' end as varchar(10)) "src_null_status",
ic.column_name "src_pk_column_name", ic.position "src_pk_column_position", 
 case data_type_name
      when 'ALPHANUM'  then 'string' 
      when 'BIGINT'  then 'bigint'  
      when 'BINARY'  then 'binary'  
      when 'BINTEXT'  then 'binary'  
      when 'BLOB'  then 'binary'  
      when 'BOOLEAN'  then 'boolean'  
      when 'CHAR'  then 'string'  
      when 'CLOB'  then 'string'  
      when 'DATE'  then 'date'  
      when 'DECIMAL'  then 'decimal(' || cast(c.length as varchar(10)) || ',' || cast(c.scale as varchar(10)) || ')'  
      when 'DOUBLE'  then 'double'  
      when 'INTEGER'  then 'int'  
      when 'NCHAR'  then 'string'  
      when 'NCLOB'  then 'string'  
      when 'NVARCHAR'  then 'string'  
      when 'REAL'  then 'float'  
      when 'SECONDDATE'  then 'timestamp'   
      when 'SHORTTEXT'  then 'string'  
      when 'SMALLDECIMAL'  then 'decimal' || cast(c.length as varchar(10)) || ',' || cast(c.scale as varchar(10)) || ')'  
      when 'SMALLINT'  then 'smallint'  
      when 'ST_GEOMETRY'  then 'string'  
      when 'ST_POINT'  then 'string'  
      when 'TEXT'  then 'string'  
      when 'TIME'  then 'string'  
      when 'TIMESTAMP'  then 'timestamp'  
      when 'TINYINT'  then 'tinyint'  
      when 'VARBINARY'  then 'binary'  
      when 'VARCHAR'  then 'string'  
      else 'unknown'
end "tgt_data_type",
cast(case when c.is_nullable = 'FALSE' then 'NOT NULL' else '' end as varchar(10)) "tgt_null_status",
v.DDTEXT "src_column_comment"
from sys.table_columns c 
left join {df_tbl2sync.source_schema}.DD03VT v
on v.tabname = c.table_name
and v.fieldname = c.column_name
and v.ddlanguage = 'E' 
left join (select ic.column_name, ic.position, ic.schema_name, ic.table_name 
from sys.indexes i 
join sys.index_columns ic 
on i.schema_name = ic.schema_name 
and i.table_name = ic.table_name 
and i.constraint in ('PRIMARY KEY') 
and ic.constraint in ('PRIMARY KEY')) ic 
on ic.schema_name = c.schema_name 
and ic.table_name = c.table_name 
and ic.column_name = c.column_name 
where c.schema_name = '{df_tbl2sync.source_schema}' 
and c.table_name = '{df_tbl2sync.source_table}' 
order by c.position"""
    df = dif_spark.read.format("jdbc").options(**p_jdbc_options).option("query", query).load()
    if df.isEmpty():
        return None

    df = df.withColumn("src_column_alias", func.col("src_column_name"))
    ## apply renaming only when special characters are found
    if df_tbl2sync.special_character_substitution:
        df = replace_special_character(df_tbl2sync.special_character_substitution, df, column_name='src_column_alias')
    return df


def load_target_table_cluster_columns(dif_spark: SparkSession, target_table_name: str, lg: logging.Logger) -> Optional[DataFrame]:
    """
    Extracts clustering columns from the target table metadata.

    Args:
        dif_spark (SparkSession): Active Spark session.
        target_table_name (str): Fully qualified target table name.
        lg (logging.Logger): Logger instance for warnings and messages.

    Returns:
        Optional[DataFrame]: DataFrame containing clustering column names and positions,
                             or None if no clustering columns exist.
    """

    # Execute the DESCRIBE EXTENDED query
    query = f"DESCRIBE EXTENDED {target_table_name}"

    try:
        df = dif_spark.sql(query)
    except Exception as err_txt:
        lg.error(f"Failed to execute query: {query}. Error: {err_txt}")
        return None

    # Extract row containing clusteringColumns
    clustering_info = df.filter(df.data_type.contains("clusteringColumns")).select("data_type").first()

    # Return None if no clustering columns are found
    if not clustering_info:
        return None

    # Extract clustering columns using a refined regex pattern
    match = re.search(r'clusteringColumns=\[\[(.*?)\]\]', clustering_info.data_type)  # type: ignore
    if not match:
        return None  # Return None if 'clusteringColumns' exists but is empty

    # Extract column names from the matched string
    clustering_columns = match.group(1).split('"],["')

    # Create DataFrame with clustering column names
    df_cluster_columns = dif_spark.createDataFrame(
        [Row(tgt_cluster_column_name=col.strip('"')) for col in clustering_columns])

    # Assign row numbers as clustering column positions
    window_spec = Window.orderBy(func.lit(1))
    return df_cluster_columns.withColumn("tgt_cluster_column_position", func.row_number().over(window_spec))


def load_target_table_columns(dif_spark: SparkSession, df_tbl: Row, lg: logging.Logger) -> Optional[DataFrame]:
    """
    Loads target table columns, including primary key and clustering column details.

    Args:
        dif_spark (SparkSession): Active Spark session.
        df_tbl (Row): Metadata row containing table synchronization details.
        lg (logging.Logger): Logger instance for warnings and messages.

    Returns:
        Optional[DataFrame]: DataFrame containing target table columns and metadata,
                             or None if the table does not exist.
    """

    target_table_name = f"{df_tbl.target_catalog}.{df_tbl.target_schema}.{df_tbl.target_table}"
    # Load clustering columns
    df_cluster_cols = load_target_table_cluster_columns(dif_spark, target_table_name, lg)

    # Query to retrieve target table columns and primary key details
    query = f"""
        SELECT 
            c.column_name AS tgt_column_name, 
            c.ordinal_position + 1 AS tgt_column_position,
            kcu.column_name AS tgt_pk_column_name, 
            kcu.ordinal_position AS tgt_pk_column_position
        FROM system.information_schema.columns c
        LEFT JOIN system.information_schema.table_constraints tc 
            ON c.table_catalog = tc.table_catalog 
            AND c.table_schema = tc.table_schema 
            AND c.table_name = tc.table_name 
            AND tc.constraint_type = 'PRIMARY KEY'
        LEFT JOIN system.information_schema.key_column_usage kcu 
            ON c.table_catalog = kcu.table_catalog 
            AND c.table_schema = kcu.table_schema 
            AND c.table_name = kcu.table_name 
            AND c.column_name = kcu.column_name 
            AND tc.constraint_name = kcu.constraint_name
        WHERE c.table_catalog = '{df_tbl.target_catalog}' 
            AND c.table_schema = '{df_tbl.target_schema}' 
            AND c.table_name = '{df_tbl.target_table}'
    """

    # Execute query
    try:
        df_tgt_cols = dif_spark.sql(query)
    except Exception as err_txt:
        lg.error(f"Failed to execute query: {query}. Error: {err_txt}")
        return None

    # Return None if no columns are found
    if df_tgt_cols.isEmpty():
        return None

    # If clustering columns exist, join with target table columns
    if df_cluster_cols:
        df_tgt_tbl_cols = df_tgt_cols.join(df_cluster_cols,
                                           df_tgt_cols["tgt_column_name"] == df_cluster_cols["tgt_cluster_column_name"],
                                           how="left")
    else:
        # Add empty clustering column fields if no clustering columns exist
        df_tgt_tbl_cols = (df_tgt_cols.withColumn("tgt_cluster_column_name", func.lit(None).cast("String")).withColumn(
            "tgt_cluster_column_position", func.lit(None).cast("Integer")))

    # Return ordered DataFrame by column position
    return df_tgt_tbl_cols.orderBy(func.col("tgt_column_position"))


def build_column_map(dif_spark: SparkSession, df_tbl2sync: Row, df_src: DataFrame, lg: logging.Logger) -> Optional[
    DataFrame]:
    """
    Builds a column mapping DataFrame by joining source and target table structures.

    Args:
        dif_spark (SparkSession): Active Spark session.
        df_tbl2sync (Row): Metadata row containing table synchronization details.
        df_src (DataFrame): Source table columns as a DataFrame.
        lg (logging.Logger): Logger instance for warnings and messages.

    Returns:
        Optional[DataFrame]: DataFrame containing column mappings, or None if target table is missing.
    """

    # Load target table columns
    df_tgt = load_target_table_columns(dif_spark, df_tbl2sync, lg)
    if df_tgt is None:
        return None  # Return None if the target table does not exist

    df_tgt = df_tgt.cache()

    try:
        # Perform full join between source and target columns
        df_column_map = (
            df_src.join(df_tgt, on=[df_src["src_column_alias"] == df_tgt["tgt_column_name"]], how="full")
            .orderBy(func.col("tgt_column_position"))
            .withColumn("src_column_expression", func.lit(None).cast("String"))
        )

        # Process computed columns if defined
        if df_tbl2sync.computed_column:
            computed_columns = json.loads(df_tbl2sync.computed_column)
            if computed_columns:
                expr_conditions = func.when(func.lit(False), func.lit(None))  # Initialize empty condition
                alias_conditions = func.when(func.lit(False), func.lit(None))
                pos_conditions = func.when(func.lit(False), func.lit(None))

                for computed_col in computed_columns:
                    tgt_col = computed_col["tgt_column"]
                    src_expr = computed_col["src_column_expression"]

                    expr_conditions = expr_conditions.when(func.col("tgt_column_name") == func.lit(tgt_col),
                                                           func.lit(src_expr))
                    alias_conditions = alias_conditions.when(func.col("tgt_column_name") == func.lit(tgt_col),
                                                             func.lit(tgt_col))
                    pos_conditions = pos_conditions.when(func.col("tgt_column_name") == func.lit(tgt_col),
                                                         func.col("tgt_column_position"))

                df_column_map = (
                    df_column_map
                    .withColumn("src_column_expression", expr_conditions.otherwise(func.col("src_column_expression")))
                    .withColumn("src_column_alias", alias_conditions.otherwise(func.col("src_column_alias")))
                    .withColumn("src_column_position", pos_conditions.otherwise(func.col("src_column_position")))
                )

        # Cache the dataframe for further usage
        df_column_map = df_column_map.cache()

        # Schema evolution check: Identify missing columns in the target
        missing_columns = df_column_map.filter(
            func.col("src_column_alias").isNotNull() & func.col("tgt_column_name").isNull()
        ).orderBy(func.col("src_column_position")).select("src_column_alias").collect()

        if missing_columns:
            missing_columns_str = ", ".join(row.src_column_alias for row in missing_columns)
            lg.warning(
                f"\nColumn(s): {missing_columns_str} in {df_tbl2sync.source_schema}.{df_tbl2sync.source_table} "
                f"not found in {df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
            )

        return df_column_map

    finally:
        # Ensure unpersist occurs even if an error happens
        df_src.unpersist()
        df_tgt.unpersist()


def get_tgt_tbl_pkey_cols(df_column_map: DataFrame) -> str:
    """
    Retrieves the primary key columns from the target table's column mapping.

    Args:
        df_column_map (Optional[DataFrame]): DataFrame containing column mapping with primary key details.

    Returns:
        str: A comma-separated string of primary key column names prefixed with 'tgt.',
             or an empty string if no primary keys exist.
    """

    if not df_column_map or df_column_map.isEmpty():
        return ""  ## return empty string

    # Extract and sort primary key columns
    tgt_pkey_cols = [
        f"tgt.{row.tgt_column_name}" for row in df_column_map
        .filter(func.col("tgt_pk_column_name").isNotNull())
        .orderBy(func.col("tgt_pk_column_position"))
        .collect()
    ]
    return ", ".join(tgt_pkey_cols) if tgt_pkey_cols else ""


def get_src_tbl_pkey_cols(df_column_map: Optional[DataFrame]) -> str:
    """
    Retrieves the primary key columns from the source table's column mapping.

    Args:
        df_column_map (Optional[DataFrame]): DataFrame containing column mapping with primary key details.

    Returns:
        str: A comma-separated string of primary key column names prefixed with 'src.',
             or an empty string if no primary keys exist.
    """

    # Handle None or empty DataFrame cases
    if df_column_map is None or df_column_map.isEmpty():
        return ""  # Return empty string if no valid data

    # Extract and sort primary key columns
    src_pkey_cols = [
        f"src.{row.src_column_name}" for row in df_column_map
        .filter(func.col("src_pk_column_name").isNotNull() & func.col("src_column_name").isNotNull())
        .orderBy(func.col("src_pk_column_position"))
        .collect()
    ]
    return ", ".join(src_pkey_cols) if src_pkey_cols else ""


def get_operation_metrics_on_delta_table(dif_spark: SparkSession, delta_table_name: str, data: dict) -> dict:
    """
    Retrieves the latest operation metrics from a Delta table based on load type.

    Args:
        dif_spark (SparkSession): Active Spark session.
        delta_table_name (str): Name of the Delta table.
        data (dict): Dictionary containing metadata, including 'load_type'.

    Returns:
        dict: Dictionary containing the operation metrics of the latest relevant operation.
    """

    # Load Delta Table
    delta_table = DeltaTable.forName(dif_spark, delta_table_name)

    # Determine the relevant operations to filter
    if data['load_type'] in ('merge-full', 'merge-incremental'):
        operation_filter = "operation = 'MERGE'"
    else:
        operation_filter = "operation IN ('WRITE', 'CREATE TABLE AS SELECT')"

    # Retrieve the latest operation matching the filter
    last_operation = (delta_table.history().filter(operation_filter).orderBy("version", ascending=False).select(
        "operationMetrics").first())
    # Handle case where no matching operation is found
    if last_operation is None:
        return {}
    return last_operation["operationMetrics"]


def save_pkey_column_data(dif_spark: SparkSession, df_tbl2sync: Row, pk_key_columns: str):
    """
    Extracts primary key column data from the source table and writes it to a Delta table in batches.

    Args:
        dif_spark (SparkSession): Active Spark session.
        df_tbl2sync (Row): Metadata containing source and target table details.
        pk_key_columns (str): Comma-separated primary key columns.
    """
    order_by_clause = ""
    offset_value = 0
    batch_size = 10000000
    read_count = batch_size
    data = {"load_type": 'append'}
    delta_table_name = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}_pkey_data"

    if len(pk_key_columns) >= 0:
        order_by_clause = f"order by {pk_key_columns}"

    try:
        if dif_spark._jsparkSession.catalog().tableExists(delta_table_name):
            dif_spark.sql(f"DROP TABLE {delta_table_name}")
    except AnalysisException:
        pass  # Table doesn't exist, safe to proceed
    
    while read_count == batch_size:
        limit_clause = f'limit {batch_size} offset {offset_value} '
        read_query = f'select {pk_key_columns} from {df_tbl2sync.source_schema}."{df_tbl2sync.source_table}" as src {order_by_clause} {limit_clause}'
        #        print(read_query)
        df_source = dif_spark.read.format("jdbc").options(**jdbc_options).option("query", read_query).load()
        df_source.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(delta_table_name)
        operation_metrics = get_operation_metrics_on_delta_table(dif_spark, delta_table_name, data)
        #        print(operation_metrics)
        inserted_count = int(operation_metrics.get("numOutputRows", 0))
        offset_value += inserted_count
        read_count = inserted_count


# Function to upload log file to S3
def upload_logfile_to_s3(logfilename: str, s3bucket: str, s3filepath_name: str):
    """Uploads the log file to an S3 bucket."""
    try:
        s3_client = boto3.client("s3")
        s3_client.upload_file(logfilename, s3bucket, s3filepath_name)
        print(f"Log file uploaded to S3: s3://{s3bucket}/{s3filepath_name}")
    except Exception as e:
        print(f"Error uploading log to S3: {str(e)}")


def process_table(df_tbl, dif_spark, lg: logging.Logger):
    """
    Processes a source table by building a column map, identifying primary key columns,
    and saving the relevant data. Logs information about the processing status, such
    as whether a primary key was found, or if the related data was successfully loaded.

    Args:
        dif_spark: An instance of a Spark session used for interacting with tables.
        df_tbl: An object representing table metadata including information about
            the source and target schema, catalog, and table name.
        lg: An instance of a logger used for logging messages.

    Raises:
        ValueError: If provided arguments are invalid or if a required condition
            is not fulfilled during table processing.
    """
    start_time = datetime.now()
    df_src = load_source_table_columns(dif_spark, jdbc_options, df_tbl)
    df_column_map = build_column_map(dif_spark, df_tbl, df_src, lg)
    pk_columns = get_src_tbl_pkey_cols(df_column_map) or get_tgt_tbl_pkey_cols(df_column_map).replace('tgt.', 'src.')
    if pk_columns and pk_columns.strip():  # Ensures pk_columns is not empty or just whitespace
        save_pkey_column_data(dif_spark, df_tbl, pk_columns)
        end_time = datetime.now()
        lg.info(f"{df_tbl.target_catalog}.{df_tbl.target_schema}.{df_tbl.target_table}: {pk_columns} data loaded. . Duration: {round((end_time - start_time).total_seconds()/60, 2)}")
        print(f"{df_tbl.target_catalog}.{df_tbl.target_schema}.{df_tbl.target_table}: {pk_columns} data loaded. Duration: {round((end_time - start_time).total_seconds()/60, 2)}")
    else:
        end_time = datetime.now()
        lg.info(f"{df_tbl.target_catalog}.{df_tbl.target_schema}.{df_tbl.target_table}: No primary key found! Duration: {round((end_time - start_time).total_seconds()/60, 2)}")
        print(f"{df_tbl.target_catalog}.{df_tbl.target_schema}.{df_tbl.target_table}: No primary key found! Duration: {round((end_time - start_time).total_seconds()/60, 2)}")



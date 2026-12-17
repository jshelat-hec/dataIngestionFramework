import inspect
import logging, re, json, os, boto3
from logging import Logger, FileHandler, Handler
import pandas as pd
from typing import Optional, List, Tuple, Union
from databricks.sdk.runtime import dbutils
from delta.tables import DeltaTable
from datetime import datetime, timedelta
from pyspark.sql import Row, functions as func, DataFrame, SparkSession, Column

def init_sync_rec(df_tbl2sync: Row) -> dict:
    """
    Initializes a data dictionary for the synchronization process.
    Args:
        df_tbl2sync (Row): Row containing source and target table metadata
    Returns:
        dict: A dictionary initialized with default values for synchronization
    """
    try:
        # Build source and target object names
        # Initialize data dictionary
        sync_rec = {
            "source_object_name": f"{df_tbl2sync.source_system}.{df_tbl2sync.source_schema}.{df_tbl2sync.source_table}",
            "target_object_name": f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}",
            "load_type": "x",  # Placeholder, to be updated later
            "error": None,
            "target_timestamp1": None,
            "target_timestamp2": None,
            "adjusted_target_timestamp1": None,
            "adjusted_target_timestamp2": None,
            "source_timestamp1": None,
            "source_timestamp2": None,
            "filter_expression": "",
            "records_read": 0,
            "records_inserted": 0,
            "records_updated": 0,
            "records_deleted": 0,
            "src_table_record_count": 0,
            "tgt_table_record_count": 0,
            "sync_start_time": None,
            "sync_end_time": None,
            "sync_time_in_minutes": None,
            "load_start_utc_micros": None,  # Spark current_timestamp() before the first write; de-dup checks keys loaded after it
            "dedup_rows_deleted": 0,
            "dedup_tied_keys": 0,           # keys whose newest copies share the same timestamp; kept, not deleted
            "cluster_keys_changed": False   # set by sync_liquid_cluster; housekeeping runs OPTIMIZE FULL only then (fix plan 4.1)
        }
        return sync_rec
    except AttributeError as err_text:
        # Handle missing attributes in df_tbl2sync
        function_name = inspect.currentframe().f_code.co_name
        print(f"Function: {function_name}: Error: {err_text}")
        return {}


def log_message(lg: Optional[logging.Logger], level: str, message: str) -> None:
    """
    Write a message to the logger, or print it when no logger is available.
    Args:
        lg (logging.Logger): logging handle, may be None
        level (str): logging level name, e.g. "info", "warning", "error"
        message (str): message text
    """
    if lg:
        getattr(lg, level)(message)
    else:
        print(message)


def has_value(value) -> bool:
    """
    True when a config value is set: not NULL and not empty or blank (fix plan 5.1).
    Args:
        value: config value
    Returns:
        bool: True if the value is set
    """
    return value is not None and str(value).strip() != ""


def is_incremental(df_tbl2sync: Row) -> bool:
    """
    A table is incremental when timestamp_expression or timestamp_query is set, and wipeNload when both are
    NULL or empty (fix plan 5.1: one rule everywhere).
    Args:
        df_tbl2sync (Row): Row containing table synchronization metadata
    Returns:
        bool: True for an incremental table
    """
    return has_value(df_tbl2sync.timestamp_expression) or has_value(df_tbl2sync.timestamp_query)


DEFAULT_BATCH_SIZE = 1000000    # used when batch_size is NULL or not positive (fix plan 5.4, owner 2026-12-17)


def get_batch_size(df_tbl2sync: Row, lg: Optional[logging.Logger] = None) -> int:
    """
    Number of source rows read per batch: batch_size from the config, or DEFAULT_BATCH_SIZE when it is NULL or
    not a positive number (fix plan 5.4).
    Args:
        df_tbl2sync (Row): Row containing table synchronization metadata
        lg (logging.Logger): logging handle
    Returns:
        int: batch size
    """
    value = getattr(df_tbl2sync, "batch_size", None)
    try:
        size = int(value) if value is not None else 0
    except (TypeError, ValueError):
        size = 0
    if size > 0:
        return size
    log_message(lg, "info", f"batch_size is '{value}' for {df_tbl2sync.target_table}; using {DEFAULT_BATCH_SIZE}.")
    return DEFAULT_BATCH_SIZE


def exec_query(dif_spark: SparkSession, jdbc_option: dict, query_str: str, lg: logging.Logger = None,
               raise_on_error: bool = False) -> Optional[DataFrame]:
    """
    Run a query with spark.sql (jdbc_option empty) or over JDBC (jdbc_option set).
    Args:
        dif_spark (SparkSession): Active Spark session
        jdbc_option (dict): JDBC options; empty or None runs the query in Databricks
        query_str (str): query to run
        lg (logging.Logger): logging handle
        raise_on_error (bool): when True, log the error and re-raise it; when False, log it and return None
    Returns:
        Optional[DataFrame]: result DataFrame, or None on error when raise_on_error is False
    """
    try:
        if jdbc_option:
            df = dif_spark.read.format("jdbc").options(**jdbc_option).option("query", query_str).load()
        else:
            df = dif_spark.sql(query_str)
        return df

    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        log_message(lg, "error", f"Function: {function_name} Query: {query_str} Error: {err_text}")
        if raise_on_error:
            raise
        return None


def source_system_init(dif_spark: SparkSession, dif_config_catalog_schema: str, source_type: str, source_system: str,
                       data_sync_category: str, data_sync_frequency: str) -> list[Row]:
    """
    Retrieve configuration details for a source system from the metadata catalog.
    Args:
        dif_spark (SparkSession): Active Spark session
        dif_config_catalog_schema (str): Data ingestion framework's config catalog and schema. e.g., dev_data_ingestion_framework.config
        source_type (str): Type of the source system (e.g., "RDBMS", "API")
        source_system (str): Specific source system name
        data_sync_category (str): Sync category filter
        data_sync_frequency (str): Sync frequency filter
    Returns:
        Optional[List[Row]]: List of Rows if data exists, otherwise None
    """
    query_str = f"""select s.source_type, s.target_catalog, s.target_schema, s.audit_columns, s.s3bucket_log_path, s.source_table_metadata_query, s.source_table_comment_query, s.source_table_column_comment_query, s.target_table_metadata_query, s.target_table_exists_query, s.target_table_pkey_exists_query, s.dif_timestamps_catalog_schema, s.dif_logs_catalog_schema, t.* from {dif_config_catalog_schema}.{source_type}_source_table as t inner join {dif_config_catalog_schema}.source_system as s on t.source_system = s.source_system where s.source_type = '{source_type}' and s.source_system = '{source_system}' and  ifnull(t.data_sync_category, '%') like '{data_sync_category}' and ifnull(t.data_sync_frequency, '%') like '{data_sync_frequency}' and t.suspend_sync = false order by t.sync_order, t.target_table"""
    try:
        df = exec_query(dif_spark, {}, query_str, None)
        return df.collect() if df else []
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        print(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        return []


# def create_timestamps_table(dif_spark: SparkSession, df_tbl2sync: Row, catalog_name: str, lg: logging.Logger) -> bool:
#     """
#     Create the timestamp table if it does not exist.
#     Args:
#         dif_spark (SparkSession): Active Spark session
#         df_tbl2sync (Row): Row containing table details
#         catalog_name (str): Name of catalog where the timestamp table is to be created
#         lg (logging.logger): logging handle
##     Returns:
#         bool: True or False
#     """
#     timestamp_table_name = f"{df_tbl2sync.dif_timestamps_catalog_schema}.{df_tbl2sync.source_type}_{df_tbl2sync.source_system}_timestamps"
#
#     # SQL to create table
#     query_str = f"""CREATE TABLE IF NOT EXISTS {timestamp_table_name}
#     (
#         target_catalog STRING,
#         target_schema STRING,
#         target_table STRING,
#         timestamp1 string,
#         timestamp2 string,
#         zdtim_created_utc TIMESTAMP NOT NULL,
#         zdtim_updated_utc TIMESTAMP NOT NULL
#     )
#     """
#     try:
#         df = dif_spark.sql(query_str)
#         if not df:
#             return False
#         df = dif_spark.sql(
#             f"ALTER TABLE {timestamp_table_name} SET TBLPROPERTIES('delta.feature.allowColumnDefaults' = 'supported')")
#         if not df:
#             return False
#         dif_spark.sql(f"ALTER TABLE {timestamp_table_name} ALTER COLUMN zdtim_created_utc SET DEFAULT current_timestamp()")
#         if not df:
#             return False
#         df = dif_spark.sql(f"ALTER TABLE {timestamp_table_name} ALTER COLUMN zdtim_updated_utc SET DEFAULT current_timestamp()")
#         return True if df else False

#     except Exception as err_text:
#         lg.error(f"Error creating or configuring table {timestamp_table_name}: {err_text}")
#         return False


def read_timestamp_value(dif_spark: SparkSession, df_tbl2sync: Row, sync_rec: dict, lg: logging.Logger = None) -> bool:
    """
    Read and save timestamp values in the 'sync_rec' dictionary
    Args:
        dif_spark (SparkSession): Active Spark session
        df_tbl2sync (Row): Row containing table details
        sync_rec (dict): Dictionary to store timestamp values
        lg (logging.logger): logging handle
    Returns:
        bool: True or False
    """
    timestamp_table_name = f"{df_tbl2sync.dif_timestamps_catalog_schema}.{df_tbl2sync.source_type}_{df_tbl2sync.source_system}_timestamps"

    query_str = f"""SELECT timestamp1, timestamp2 FROM {timestamp_table_name} WHERE target_catalog = '{df_tbl2sync.target_catalog}' AND target_schema = '{df_tbl2sync.target_schema}' AND target_table = '{df_tbl2sync.target_table}'"""

    try:
        df = exec_query(dif_spark, {}, query_str, lg)
        ts_row = df.head(1)         # list of type Row
        if ts_row:
            sync_rec['target_timestamp1'] = ts_row[0]['timestamp1']
            sync_rec['target_timestamp2'] = ts_row[0]['timestamp2']
        else:
            sync_rec['target_timestamp1'] = None
            sync_rec['target_timestamp2'] = None
        return True
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        if lg:
            lg.error(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        else:
            print(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        return False


def write_timestamp_value(dif_spark: SparkSession, df_tbl2sync: Row, sync_rec: dict, lg: logging.Logger = None) -> bool:
    """
    Write or update timestamp values in the sync_ts table using a MERGE statement.
    The function either updates existing records with new timestamp values or inserts new records
    if no matching record is found. It ensures data integrity by handling NULL values properly.
    Args:
        dif_spark (SparkSession): Active Spark session used to execute SQL commands
        df_tbl2sync (Row): Row object containing metadata like source_type, source_system,
                           target_catalog, target_schema, and target_table
        sync_rec (dict): Dictionary containing 'source_timestamp1' and 'source_timestamp2'
        lg (logging.Logger): Logger object for logging errors and info messages

    Returns:
        bool: True if the MERGE operation was successful, False otherwise
    """
    # Construct table name for better readability
    timestamp_table_name = f"{df_tbl2sync.dif_timestamps_catalog_schema}.{df_tbl2sync.source_type}_{df_tbl2sync.source_system}_timestamps"
    query_str = ""
    try:
        # Safely handle NULL values and properly format timestamps
        source_timestamp1 = f"'{sync_rec['source_timestamp1']}'" if sync_rec['source_timestamp1'] and sync_rec[
            'source_timestamp1'] != "None" else "NULL"
        source_timestamp2 = f"'{sync_rec['source_timestamp2']}'" if sync_rec['source_timestamp2'] and sync_rec[
            'source_timestamp2'] != "None" else "NULL"

        # Build the MERGE SQL query
        query_str = f"""
        MERGE INTO {timestamp_table_name} AS tgt
        USING (
            SELECT 
                '{df_tbl2sync.target_catalog}' AS target_catalog, 
                '{df_tbl2sync.target_schema}' AS target_schema, 
                '{df_tbl2sync.target_table}' AS target_table, 
                {source_timestamp1} AS timestamp1, 
                {source_timestamp2} AS timestamp2
        ) AS src
        ON tgt.target_catalog = src.target_catalog 
           AND tgt.target_schema = src.target_schema 
           AND tgt.target_table = src.target_table
        WHEN MATCHED THEN 
            UPDATE SET 
                zdtim_updated_utc = current_timestamp(), 
                timestamp1 = src.timestamp1, 
                timestamp2 = src.timestamp2
        WHEN NOT MATCHED THEN 
            INSERT (target_catalog, target_schema, target_table, timestamp1, timestamp2) 
            VALUES (src.target_catalog, src.target_schema, src.target_table, src.timestamp1, src.timestamp2)
        """
        df = exec_query(dif_spark, {}, query_str, lg, raise_on_error=True)
        return True if df else False
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        if lg:
            lg.error(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        else:
            print(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        return False


def get_source_system_option(scope_name: str) -> dict:
    """
    Retrieves source system options based on the provided scope name.
    Args:
        scope_name (str): Name of the secret scope
    Returns:
        dict: Connection options for the source system
    Raises:
        ValueError: If the scope_name is unsupported.
    """
    # Common JDBC scopes
    # Handle Snowflake separately
    if scope_name == "snowflake":
        return {
                "sfAccountName": dbutils.secrets.get(scope=scope_name, key="account_name"),
                "sfURL" : dbutils.secrets.get(scope=scope_name, key="account"),
                "sfUser" : dbutils.secrets.get(scope=scope_name, key="user"),
                "sfPassword" : dbutils.secrets.get(scope=scope_name, key="password"),
                "sfDatabase" : dbutils.secrets.get(scope=scope_name, key="database"),
                "sfSchema" : dbutils.secrets.get(scope=scope_name, key="schema"),
                "sfWarehouse" : dbutils.secrets.get(scope=scope_name, key="warehouse"),
                "sfSSL" : "on"
               }    # If scope_name is unsupported
    else:
        return {
                "user": dbutils.secrets.get(scope=scope_name, key="user"),
                "password" : dbutils.secrets.get(scope=scope_name, key="password"),
                "url" : dbutils.secrets.get(scope=scope_name, key="jdbc_url"),
                "driver" : dbutils.secrets.get(scope=scope_name, key="jdbc_driver_class")
               }


def load_source_table_columns(dif_spark: SparkSession, jdbc_options: dict, df_tbl2sync: Row, lg: logging.Logger = None) -> \
        Optional[DataFrame]:
    """
    Load column metadata from the source table via JDBC.
    Args:
        dif_spark (SparkSession): Active Spark session
        jdbc_options (dict): JDBC connection options
        df_tbl2sync (Row): Metadata row containing source table details
        lg (logging.Logger): Logger object for logging errors and info messages
    Returns:
        Optional[DataFrame]: Spark DataFrame with column metadata or None if no columns found
    """
    query_str = df_tbl2sync.source_table_metadata_query.format(source_schema=df_tbl2sync.source_schema,
                                                               source_table=df_tbl2sync.source_table)
    try:
        df_src = exec_query(dif_spark, jdbc_options, query_str, lg)
        if not df_src.head(1):
            return None

        df_src = df_src.cache()
        df_src.count()  ## force caching
        return df_src
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        if lg:
            lg.error(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        else:
            print(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        return None


def build_column_clause(df: DataFrame, src_col_name: Optional[str] = None, tgt_col_name: Optional[str] = None,
                        filter_condition: Optional[Column] = None,
                        col_to_order: Optional[Union[str, Tuple[str, str], List[Tuple[str, str]]]] = None,
                        default_order: str = "asc", src_prefix: str = "", tgt_prefix: str = "",
                        quote_char: str = "`", aliasing: str = "No") -> str:
    """
    Generates a comma-separated string of columns or SQL join conditions from the given DataFrame,
    optionally filtered, ordered, prefixed, and quoted.
    Args:
        df (DataFrame): DataFrame with mapping metadata
        src_col_name (Optional[str]): Column name from source
        tgt_col_name (Optional[str]): Column name from target
        filter_condition (Optional[Column]): Optional filter to apply
        col_to_order (Optional): A string (column name), a tuple (col, direction),
                             or a list of such tuples
        default_order (str): Default sort order for string-based order_by. "asc" or "desc"
        src_prefix (str): Optional prefix for source columns
        tgt_prefix (str): Optional prefix for target columns
        quote_char (str): Character to wrap around column names (default: backtick "`")
        aliasing (str): Whether to use aliases exclusively for source columns
    Returns:
        str: Comma-separated string of column names or join conditions
    """
    try:
        if not src_col_name and not tgt_col_name:
            print("At least one of 'src_col_name' or 'tgt_col_name' must be provided.")
            return ""

        if isinstance(filter_condition, Column):
            df = df.filter(filter_condition)

        def get_sort_expr(col_name: str, direction: str):
            direction = direction.lower()
            # if direction not in ("asc", "desc"):
            #     print(f"Invalid sort direction: {direction}. Use 'asc' or 'desc'.")
            return func.col(col_name).desc() if direction == "desc" else func.col(col_name).asc()

        if col_to_order:
            if isinstance(col_to_order, str):
                df = df.orderBy(get_sort_expr(col_to_order, default_order))
            elif isinstance(col_to_order, tuple):
                df = df.orderBy(get_sort_expr(*col_to_order))
            elif isinstance(col_to_order, list):
                df = df.orderBy(*[get_sort_expr(col, direction) for col, direction in col_to_order])

        rows = df.collect()
        if not rows:
            return ""

        src_prefix = f"{src_prefix}." if src_prefix else ""
        tgt_prefix = f"{tgt_prefix}." if tgt_prefix else ""

        def quoted_col(col_name: str) -> str:
            return f"{quote_char}{col_name}{quote_char}" if quote_char else col_name

        if src_col_name and tgt_col_name:
            return " and ".join(f"{src_prefix}{quoted_col(row[src_col_name])} = {tgt_prefix}{quoted_col(row[tgt_col_name])}" for row in rows)
        elif src_col_name and tgt_col_name is None and aliasing.lower() == "yes":
            return ", ".join(f"{src_prefix}{quoted_col(row[src_col_name])} as {quoted_col(row['src_column_name'])}" for row in rows)
        elif src_col_name and tgt_col_name is None and aliasing.lower() != "yes":
           return ", ".join(f"{src_prefix}{quoted_col(row[src_col_name])}" for row in rows)
        else:
            return ", ".join(f"{tgt_prefix}{quoted_col(row[tgt_col_name])}" for row in rows)
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        print(f"Function: {function_name} Error: {err_text}")
        return ""


def target_object_exists(dif_spark: SparkSession, query_str: str, lg: logging.Logger = None) -> int:
    """
    Check if the target table has a primary key defined.
    The function queries the system.information_schema.table_constraints and key_column_usage
    to determine if a PRIMARY KEY constraint exists for the specified table.
    Args:
        dif_spark (SparkSession): Active Spark session to execute SQL commands
        query_str (Str): metadata query to check presence of target object
        lg (logging.Logger): Logger object for logging errors and info messages
    Returns:
        int:
            1 if the primary key exists,
            0 if the primary key does not exist,
           -1 if there was an error during execution
    """
    # Build the SQL query to check for primary key existence
    try:
        df = exec_query(dif_spark, {}, query_str, lg)
        if df.head(1):
            return 1  # Object exists
        else:
            return 0  # Object not found
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        if lg:
            lg.error(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        else:
            print(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        return -1


def set_target_table_properties(dif_spark: SparkSession, df_tbl2sync: Row, lg: logging.Logger = None) -> bool:
    """
    Set various Delta table properties to optimize table behavior.
    The function applies multiple table properties to a Delta table, including enabling column defaults,
    optimizing write behavior, enabling deletion vectors, and other performance improvements.
    Args:
        dif_spark (SparkSession): Active Spark session to execute SQL commands
        df_tbl2sync (Row): Row object containing target_catalog, target_schema, and target_table
        lg (logging.Logger): Logger object for logging errors and info messages
    Returns:
        bool: True if all table properties were successfully set, False otherwise
    """
    # Build table identifier for cleaner code
    target_table_name = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
    # Define the table properties to set
    target_table_properties = {
        "delta.feature.allowColumnDefaults": "'supported'",
        "delta.dataSkippingNumIndexedCols": "'-1'",
        "delta.ColumnMapping.Mode": "'name'",
        "delta.autoOptimize.optimizeWrite": "'true'",
        "delta.enableDeletionVectors": "'true'"
    }
    try:
        # Apply each property in a loop
        for prop, value in target_table_properties.items():
            query_str = f"ALTER TABLE {target_table_name} SET TBLPROPERTIES('{prop}' = {value})"
            exec_query(dif_spark, {}, query_str, lg)
        return True
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        if lg:
            lg.error(f"Function: {function_name} Error: {err_text}")
        else:
            print(f"Function: {function_name} Error: {err_text}")
        return False


def create_target_table(dif_spark: SparkSession, df_tbl2sync: Row, df_src: DataFrame, lg: logging.Logger = None) -> bool:
    """
    Create a target table in Spark based on the source DataFrame and metadata.
    This function:
    - Constructs the target table schema based on source DataFrame
    - Creates the target table
    - Applies delta table properties
    Args:
        dif_spark (SparkSession): Active Spark session
        df_tbl2sync (Row): Metadata for source and target tables
        df_src (DataFrame): Source DataFrame used to define target schema
        lg (logging.Logger): Logger object for logging
    Returns:
        bool: True if the table was created and configured successfully, False otherwise
    """
    try:
        # Construct table columns DDL from source DataFrame
        src_columns = df_src.collect()
        tab_columns = ", ".join(
            "`" + src_col.src_column_name + "`" + "    " + src_col.tgt_data_type + "    " + src_col.tgt_null_status + "    COMMENT '" + (
                        src_col.src_column_comment or "").replace("'", "\\'").replace('"', '\\"') + "'" for src_col in
            src_columns)

        # Create target table
        table_name = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
        query_str = f"CREATE TABLE {table_name} ({tab_columns})"
        exec_query(dif_spark, {}, query_str, lg, raise_on_error=True)

        # set Delta table properties
        set_target_table_properties(dif_spark, df_tbl2sync, lg)
        return True
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        if lg:
            lg.error(f"Function: {function_name} Error: {err_text}")
        else:
            print(f"Function: {function_name} Error: {err_text}")
        return False


def add_target_table_comments(dif_spark: SparkSession, jdbc_options: dict, df_tbl2sync: Row, lg: logging.Logger = None) -> bool:
    """
    Get table comments from source table and update target table.
    Args:
        dif_spark (SparkSession): Active Spark session
        jdbc_options (dict): JDBC options for metadata extraction
        df_tbl2sync (Row): Metadata for source and target tables
        lg (logging.Logger): Logger object for logging
    Returns:
        bool: True if the table was created and configured successfully, False otherwise
    """
    target_table_name = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
    query_str = df_tbl2sync.source_table_comment_query.format(source_schema=df_tbl2sync.source_schema,
                                                              source_table=df_tbl2sync.source_table)
    try:
        # Fetch table comment metadata query
        df = exec_query(dif_spark, jdbc_options, query_str, lg)
        comment = df.first()
        tbl_comment = comment[0] if comment else None
        # Set table comment if exists
        if tbl_comment:
            tbl_comment_cleaned = tbl_comment.replace("'", "\\'").replace('"', '\\"')
            query_str = f"ALTER TABLE {target_table_name} SET TBLPROPERTIES('comment' = '{tbl_comment_cleaned}')"
            exec_query(dif_spark, {}, query_str, lg)
        return True
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        if lg:
            lg.error(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        else:
            print(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        return False


def add_target_table_column_tags(dif_spark: SparkSession, jdbc_options: dict, df_tbl2sync: Row, lg: logging.Logger = None) -> bool:
    """
    Get table comments from source table and update target table.
    Args:
        dif_spark (SparkSession): Active Spark session.
        jdbc_options (dict): JDBC options for metadata extraction.
        df_tbl2sync (Row): Metadata for source and target tables.
        lg (logging.Logger): Logger object for logging.
    Returns:
        bool: True if the table was created and configured successfully, False otherwise.
    """
    target_table_name = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
    query_str = df_tbl2sync.source_table_column_comment_query.format(source_schema=df_tbl2sync.source_schema,
                                                                     source_table=df_tbl2sync.source_table)
    try:
        # Build the column comment metadata query
        # Read metadata using JDBC
        df = exec_query(dif_spark, jdbc_options, query_str, lg)
        # Set tags for columns
        for row in df.collect():
            tags = []
            for attribute in ["rollname", "domname", "checktable"]:
                value = getattr(row, attribute, None)
                if value and str(value).strip():
                    tags.append(f'"{attribute}" = "{value}"')
            if tags:
                tags_str = ', '.join(tags)
                query_str = f"""ALTER TABLE {target_table_name} ALTER COLUMN `{row.src_column_name}` SET TAGS ({tags_str});"""
                exec_query(dif_spark, {}, query_str, lg)
        return True
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        if lg:
            lg.error(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        else:
            print(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        return False


def add_additional_columns(dif_spark: SparkSession, df_tbl2sync: Row, column_type: str, lg: logging.Logger) -> bool:
    """
    Add additional columns (computed or audit) to the target table based on provided specifications.
    The function reads column specifications from JSON, adds new columns to the target table,
    sets their nullability, and applies default values where specified.
    Args:
        dif_spark (SparkSession): Active Spark session for executing SQL commands.
        df_tbl2sync (Row): Row object containing target table details and column specs.
        column_type (str): Type of columns to add ('computed columns' or 'audit columns').
        lg (logging.Logger): Logger object for logging errors and information.
    Returns:
        bool: True if columns were successfully added and modified, False otherwise.
    """

    column_specs = None
    # Parse column specifications based on column_type
    try:
        if df_tbl2sync.computed_column and column_type == 'computed columns':
            column_specs = json.loads(df_tbl2sync.computed_column)
        elif df_tbl2sync.audit_columns and column_type == 'audit columns':
            column_specs = json.loads(df_tbl2sync.audit_columns)

        # If there are no columns to process, exit early
        if not column_specs:
            return True
    except json.JSONDecodeError as err_text:
        function_name = inspect.currentframe().f_code.co_name
        if lg:
            lg.error(f"{function_name}: column_type: {column_type} Error: {err_text}")
        else:
            print(f"{function_name}: column_type: {column_type} Error: {err_text}")
        return False

    target_table_name = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
    query_str = ""
    # Process each column specification
    try:
        for col_spec in column_specs:
            tgt_column = col_spec.get("tgt_column")
            tgt_column_type = col_spec.get("tgt_column_type")
            tgt_column_comment = col_spec.get("tgt_column_comment")
            tgt_column_nullability = col_spec.get("tgt_column_nullability")
            tgt_column_default = col_spec.get("tgt_column_default")

            if tgt_column:
                # Add the column; COMMENT only when a comment is configured (fix plan 5.7)
                comment_clause = ""
                if has_value(tgt_column_comment):
                    comment_text = str(tgt_column_comment).replace("\\", "\\\\").replace('"', '\\"')
                    comment_clause = f' COMMENT "{comment_text}"'
                query_str = f"""ALTER TABLE {target_table_name} ADD COLUMN {tgt_column} {tgt_column_type}{comment_clause};"""
                exec_query(dif_spark, {}, query_str, lg)

                # Set nullability if specified
                if tgt_column_nullability:
                    query_str = f"""ALTER TABLE {target_table_name} ALTER COLUMN {tgt_column} SET {tgt_column_nullability};"""
                    exec_query(dif_spark, {}, query_str, lg)

                # Set default value if specified
                if tgt_column_default:
                    query_str = f"""ALTER TABLE {target_table_name} ALTER COLUMN {tgt_column} SET DEFAULT {tgt_column_default};"""
                    exec_query(dif_spark, {}, query_str, lg)
        return True
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        if lg:
            lg.error(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        else:
            print(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        return False


def create_target_table_pkey(dif_spark: SparkSession, df_tbl2sync: Row, df_src: DataFrame, lg: logging.Logger = None) -> bool:
    """
        Add a primary key constraint to the target table based on source DataFrame metadata.
        The function constructs and executes an ALTER TABLE statement to add a primary key,
        with "RELY" specified to allow query optimizations even if the constraint is not enforced.
        Args:
            dif_spark (SparkSession): Active Spark session for executing SQL commands.
            df_tbl2sync (Row): Metadata for source and target tables.
            df_src (DataFrame): Source DataFrame containing primary key column information.
            lg (logging.Logger): Logger object for logging.
        Returns:
            bool: True if the primary key was successfully added, False otherwise.
        """
    query_str = ""
    try:
        filter_by = func.col("src_pk_column_name").isNotNull()  # need only primary key columns
        order_by = "src_pk_column_position"
        pk_key_cols = build_column_clause(df_src, "src_pk_column_name", None, filter_by, order_by, "asc", "", "", "`", "No")

        if pk_key_cols:
            # Build the ALTER TABLE SQL statement
            target_table_name = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
            query_str = f"ALTER TABLE {target_table_name} ADD PRIMARY KEY ({pk_key_cols}) RELY"
            exec_query(dif_spark, {}, query_str, lg)
        else:
            if lg:
                lg.info(f"No primary key found for table {df_tbl2sync.target_table}.")
            else:
                print(f"No primary key found for table {df_tbl2sync.target_table}.")
        return True
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        if lg:
            lg.error(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        else:
            print(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        return False


def check_and_create_target_table(dif_spark: SparkSession, jdbc_options: dict, df_tbl2sync: Row, df_src: DataFrame, sync_rec: dict, lg: logging.Logger = None) -> str:
    is_table_created = 'No'
    query_str = ""
    try:
        query_str = df_tbl2sync.target_table_exists_query.format(target_catalog=df_tbl2sync.target_catalog,
                                                                       target_schema=df_tbl2sync.target_schema,
                                                                       target_table=df_tbl2sync.target_table)
        table_exists = target_object_exists(dif_spark, query_str, lg)
        if table_exists == -1:  ## error occurred when checking existence of target table
            return is_table_created
        if table_exists == 0:  ## table does not exist
            if not create_target_table(dif_spark, df_tbl2sync, df_src, lg):
                return is_table_created

            # Add comments to target table
            add_target_table_comments(dif_spark, jdbc_options, df_tbl2sync, lg)
            # Add column tags to target table
            add_target_table_column_tags(dif_spark, jdbc_options, df_tbl2sync, lg)

            # Apply post-creation SQL if available. It is Databricks SQL, so it runs with spark.sql
            # (empty JDBC options), not on the source system (fix plan 3.1).
            if (df_tbl2sync.post_creation_sql or "").strip():
                query_str = df_tbl2sync.post_creation_sql
                if exec_query(dif_spark, {}, query_str, lg) is not None:
                    log_message(lg, "info", f"post_creation_sql applied to {df_tbl2sync.target_catalog}."
                                            f"{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}: {query_str}")

            # Add computed columns, if any - add these first before adding audit columns
            add_additional_columns(dif_spark, df_tbl2sync, column_type='computed columns', lg=lg)

            # Add audit columns
            add_additional_columns(dif_spark, df_tbl2sync, column_type='audit columns', lg=lg)

            is_table_created = 'Yes'  # set table created
            # Create an empty timestamp record for target table
            if is_incremental(df_tbl2sync):
                write_timestamp_value(dif_spark, df_tbl2sync, sync_rec, lg)
        else:
            is_table_created = 'Yes'        ## table exists

        query_str = df_tbl2sync.target_table_pkey_exists_query.format(target_catalog=df_tbl2sync.target_catalog,
                                                                           target_schema=df_tbl2sync.target_schema,
                                                                           target_table=df_tbl2sync.target_table)
        pkey_exists = target_object_exists(dif_spark, query_str, lg)
        if pkey_exists == 0:  ## pkey does not exist
            create_target_table_pkey(dif_spark, df_tbl2sync, df_src, lg)

        return is_table_created
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        if lg:
            lg.error(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        else:
            print(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        return is_table_created


def load_target_table_cluster_columns(dif_spark: SparkSession, target_table_name: str, lg: logging.Logger = None) -> Optional[DataFrame]:
    """
    Extract clustering columns from the target table metadata.
    Args:
        dif_spark (SparkSession): Active Spark session.
        target_table_name (str): Fully qualified target table name.
        lg (logging.Logger): Logger object for logging errors and info messages.
    Returns:
        Optional[DataFrame]: DataFrame containing clustering column names and positions,
                             or None if no clustering columns exist.
    """
    query_str = f"DESCRIBE EXTENDED {target_table_name}"
    try:
        # Execute the DESCRIBE EXTENDED query
        df = exec_query(dif_spark, {}, query_str, lg)
        if not df.head(1):
            return None

        # Filter to row containing clusteringColumns
        lc_info = df.filter(df.col_name.contains("Table Properties")).select("data_type").head(1)

        # Return None if no clustering columns are found
        if not lc_info or not lc_info[0].data_type:
            return None

        lc_auto = None
        lc_cols = None

        # Extract clustering columns using a refined regex pattern
        pattern = r"(clusterByAuto|clusteringColumns)=(\[(?:\[.*?\](?:,\[.*?\])*)\]|[^,\]]+)"
        matches = re.findall(pattern, lc_info[0].data_type)

        for key, val in matches:
            if key == "clusterByAuto":
                lc_auto = val.strip().lower()
            elif key == "clusteringColumns":
            # Example value: '[["BELNR"],["/SAPF15/STATUS"]]'
                cleaned = val.strip("[]")
                cleaned = cleaned.replace("[", "").replace("]", "").replace('"', "")
                lc_cols = [c.strip() for c in cleaned.split(",") if c.strip()]

        # when clusterByAuto is true contents of "clusteringColumns may not always be empty"
        if lc_auto == 'true' or not lc_cols:
            return None  # Return None if 'clusteringColumns' is empty or clusterByAuto is true

        # Create DataFrame with clustering column names
        df_cluster_columns = dif_spark.createDataFrame([Row(tgt_cluster_column_name=col.strip('"'), tgt_cluster_column_position=colid+1) for colid, col in enumerate(lc_cols)])
        return df_cluster_columns
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        if lg:
            lg.error(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        else:
            print(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        return None


def load_target_table_columns(dif_spark: SparkSession, df_tbl: Row, lg: logging.Logger = None) -> Optional[DataFrame]:
    """
    Load target table columns, including primary key and clustering column details.
    Args:
        dif_spark (SparkSession): Active Spark session.
        df_tbl (Row): Metadata row containing table synchronization details.
        lg (logging.Logger): Logger object for logging errors and info messages.
    Returns:
        Optional[DataFrame]: DataFrame containing target table columns and metadata,
                             or None if the table does not exist.
    """
    query_str = ""
    try:
        # Load clustering columns
        target_table_name = f"{df_tbl.target_catalog}.{df_tbl.target_schema}.{df_tbl.target_table}"
        df_cluster_cols = load_target_table_cluster_columns(dif_spark, target_table_name, lg)
        if df_cluster_cols:
            quoted_col = func.when(func.col("tgt_cluster_column_name").isNotNull() & (func.col("tgt_cluster_column_name") != ""), func.col("tgt_cluster_column_name")).otherwise(func.lit(None))
            df_cluster_cols = df_cluster_cols.withColumn("tgt_cluster_column_name", quoted_col)

        # Query to retrieve target table columns and primary key details
        query_str = df_tbl.target_table_metadata_query.format(target_catalog=df_tbl.target_catalog,
                                                              target_schema=df_tbl.target_schema,
                                                              target_table=df_tbl.target_table)
        df_tgt = exec_query(dif_spark, {}, query_str, lg)

        # Return None if no columns are found
        if not df_tgt.head(1):
            return None

        # escape column names in a pair of backticks
        ## quoted_col = func.when(func.col("tgt_column_name").isNotNull() & (func.col("tgt_column_name") != ""), func.concat(func.lit("`"), func.col("tgt_column_name"), func.lit("`"))).otherwise(func.lit(None))
        quoted_col = func.when(
            func.col("tgt_column_name").isNotNull() & (func.col("tgt_column_name") != ""),
            func.col("tgt_column_name")).otherwise(func.lit(None))
        df_tgt = df_tgt.withColumn("tgt_column_name", quoted_col)

        # If clustering columns exist, join with target table columns
        if df_cluster_cols:
            df_tgt_tbl_cols = df_tgt.join(df_cluster_cols, df_tgt["tgt_column_name"] == df_cluster_cols["tgt_cluster_column_name"], how="left")
        else:
            # Add empty clustering column fields if no clustering columns exist
            df_tgt_tbl_cols = df_tgt.withColumn("tgt_cluster_column_name", func.lit(None).cast("String")).withColumn("tgt_cluster_column_position", func.lit(None).cast("Integer"))

        # Return ordered DataFrame by column position
        df_tgt_tbl_cols = df_tgt_tbl_cols.orderBy(func.col("tgt_column_position")).cache()
        df_tgt_tbl_cols.count()  ## force caching
        return df_tgt_tbl_cols
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        if lg:
            lg.error(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        else:
            print(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        return None


def build_column_map(df_tbl2sync: Row, df_src: DataFrame, df_tgt: DataFrame, lg: logging.Logger = None) -> Optional[
    DataFrame]:
    """
    Builds a column mapping DataFrame by joining source and target table structures.
    Args:
        # dif_spark (SparkSession): Active Spark session.
        df_tbl2sync (Row): Metadata row containing table synchronization details.
        df_src (DataFrame): Source table columns as a DataFrame.
        df_tgt (DataFrame): Target table columns as a DataFrame.
        lg (logging.Logger): Logger instance for warnings and messages.
    Returns:
        Optional[DataFrame]: DataFrame containing column mappings, or None if target table is missing.
    """

    ## columns that make up df_column_map
    required_cols = {"src_column_name", "src_column_position", "src_data_type", "src_null_status", "src_pk_column_name", "src_pk_column_position", "tgt_data_type", "tgt_null_status", "src_column_comment", "tgt_column_name", "tgt_column_position", "tgt_pk_column_name", "tgt_pk_column_position", "tgt_cluster_column_name", "tgt_cluster_column_position", "dml_action", "src_column_expression"}

    try:
        # Perform full join between source and target columns
        df_column_map = (
            df_src.join(df_tgt, on=[df_src["src_column_name"] == df_tgt["tgt_column_name"]], how="full")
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
#                    .withColumn("src_column_alias", alias_conditions.otherwise(func.col("src_column_alias")))
                    .withColumn("src_column_position", pos_conditions.otherwise(func.col("src_column_position")))
                    .withColumn("src_column_name",
                                func.when(func.col("src_column_expression").isNotNull(), alias_conditions).otherwise(
                                    func.col("src_column_name")))

                )

        df_column_map = df_column_map.cache()
        df_column_map.count()  ## force caching

        # Schema evolution check: Identify missing columns in the target
        missing_columns = df_column_map.filter(
            func.col("src_column_name").isNotNull() & func.col("tgt_column_name").isNull()
        ).orderBy(func.col("src_column_position")).select("src_column_name").collect()

        if missing_columns:
            missing_columns_str = ", ".join(row.src_column_name for row in missing_columns)
            if lg:
                lg.warning(
                    f"\nColumn(s): {missing_columns_str} in {df_tbl2sync.source_schema}.{df_tbl2sync.source_table} "f"not found in {df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}")
            else:
                print(
                    f"\nColumn(s): {missing_columns_str} in {df_tbl2sync.source_schema}.{df_tbl2sync.source_table} "f"not found in {df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}")

        actual_cols = set(df_column_map.columns)
        if not required_cols.issubset(actual_cols):
            function_name = inspect.currentframe().f_code.co_name
            missing_cols = required_cols - actual_cols
            if lg:
                lg.error(f"\nError in {function_name}: {missing_cols} column(s) not found in dataframe df_column_map!")
            else:
                print(f"\nError in {function_name}: {missing_cols} column(s) not found in dataframe df_column_map!")
            return None

        return df_column_map
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        if lg:
            lg.error(f"Error in {function_name}: {err_text}")
        else:
            print(f"Error in {function_name}: {err_text}")
        return None


def get_target_table_timestamp(dif_spark: SparkSession, df_tbl2sync: Row, sync_rec: dict, lg: logging.Logger = None) -> bool:
    """
    Retrieves and adjusts target table timestamps for data synchronization.
    Args:
        dif_spark (SparkSession): Active Spark session
        df_tbl2sync (Row): Row object containing table synchronization metadata
        sync_rec (dict): Dictionary to store timestamps and load type
        lg (logging.Logger): Logger for logging errors and information
    Returns:
        bool: True if successful, False otherwise
    """
    try:
        # No timestamp expression and no timestamp query (NULL or empty): wipeNload (fix plan 5.1)
        if not is_incremental(df_tbl2sync):
            sync_rec['load_type'] = 'wipeNload'
            return True

        # Default to append load type
        sync_rec['load_type'] = 'append'

        # Read existing timestamp values
        if not read_timestamp_value(dif_spark, df_tbl2sync, sync_rec, lg):
            log_message(lg, "error", f"Failed to read timestamp values for table {df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}")
            return False

        # Process timestamps and apply adjustments if needed
        for column_name in ["target_timestamp1", "target_timestamp2"]:
            timestamp = sync_rec.get(column_name)
            if timestamp is not None and df_tbl2sync.timestamp_adjustment_minutes:
                adjusted_data_column = adjust_timestamp_value(str(timestamp), df_tbl2sync.timestamp_adjustment_minutes)
            else:
                adjusted_data_column = timestamp

            # Update data dictionary
            sync_rec[column_name] = timestamp
            sync_rec["adjusted_" + column_name] = adjusted_data_column
        return True
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        sync_rec['error'] = f"{function_name}: {err_text}"
        log_message(lg, "error", f"Error in {function_name}: {err_text}")
        return False


def adjust_timestamp_value(value: str, adjustment_minutes: int) -> str:
    """
    Move a stored timestamp back by abs(adjustment_minutes) and return it in the same format (fix plan 5.2).
    Supported formats:
      - YYYYMMDD (date only; the adjustment moves it to the previous day, owner decision 5.14)
      - YYYYMMDDHHMMSS (SAP TIMESTAMP, DEC 15)
      - YYYYMMDDHHMMSS.fffffff (SAP TIMESTAMPL, DEC 21,7); the fraction is kept
      - YYYY-MM-DD HH:MM:SS[.ffffff] or with "T" (HANA TIMESTAMP as text); the fraction is kept
    Args:
        value (str): stored timestamp value
        adjustment_minutes (int): minutes to subtract (sign is ignored)
    Returns:
        str: adjusted value in the same format
    Raises:
        ValueError: for any other format, with the supported formats in the message
    """
    text = value.strip()
    delta = timedelta(minutes=abs(int(adjustment_minutes)))
    if re.fullmatch(r"\d{8}", text):
        return (datetime.strptime(text, "%Y%m%d") - delta).strftime("%Y%m%d")
    match = re.fullmatch(r"(\d{14})(\.\d+)?", text)
    if match:
        adjusted = (datetime.strptime(match.group(1), "%Y%m%d%H%M%S") - delta).strftime("%Y%m%d%H%M%S")
        return adjusted + (match.group(2) or "")
    match = re.fullmatch(r"(\d{4}-\d{2}-\d{2})([ T])(\d{2}:\d{2}:\d{2})(\.\d+)?", text)
    if match:
        base = datetime.strptime(f"{match.group(1)} {match.group(3)}", "%Y-%m-%d %H:%M:%S") - delta
        return base.strftime(f"%Y-%m-%d{match.group(2)}%H:%M:%S") + (match.group(4) or "")
    raise ValueError(f"Unsupported timestamp format '{value}' for timestamp_adjustment_minutes. Supported: "
                     f"YYYYMMDD, YYYYMMDDHHMMSS, YYYYMMDDHHMMSS.fffffff, YYYY-MM-DD HH:MM:SS[.ffffff]")


def get_table_clustering(dif_spark: SparkSession, table_name: str, lg: Optional[logging.Logger] = None) -> Optional[Tuple[bool, List[str]]]:
    """
    Read the current liquid clustering of a Delta table from DESCRIBE DETAIL.
    Args:
        dif_spark (SparkSession): Active Spark session
        table_name (str): fully qualified table name
        lg (logging.Logger): logging handle
    Returns:
        Optional[Tuple[bool, List[str]]]: (cluster_by_auto, clustering_columns), or None if it could not be read
    """
    df = exec_query(dif_spark, {}, f"DESCRIBE DETAIL {table_name}", lg)
    if df is None:
        return None
    row = df.first()
    if row is None:
        return None
    detail = row.asDict()
    cluster_by_auto = str(detail.get("clusterByAuto")).strip().lower() == "true"
    columns = detail.get("clusteringColumns") or []
    if isinstance(columns, str):            # some clients return the array as a JSON string
        try:
            columns = json.loads(columns)
        except json.JSONDecodeError:
            columns = [c.strip() for c in columns.strip("[]").replace('"', "").split(",") if c.strip()]

    def unquote(name: str) -> str:
        # DESCRIBE DETAIL quotes names with special characters, e.g. "`/PRA/DOC_NO`"
        name = str(name).strip()
        if len(name) >= 2 and name.startswith("`") and name.endswith("`"):
            name = name[1:-1].replace("``", "`")
        return name
    return cluster_by_auto, [unquote(c) for c in columns]


def parse_liquid_cluster_expression(liquid_cluster_expression: Optional[str]) -> Tuple[str, List[str]]:
    """
    Classify a liquid_cluster_expression config value.
    Args:
        liquid_cluster_expression (str): config value, e.g. None, "_AUTO_", "MANDT, `/PRA/DOC_NO`"
    Returns:
        Tuple[str, List[str]]: ("none", []) for NULL or empty, ("auto", []) for _AUTO_ (any case),
                               ("columns", [column names without backticks]) otherwise
    """
    value = (liquid_cluster_expression or "").strip()
    if not value:
        return "none", []
    if value.upper() == "_AUTO_":
        return "auto", []
    return "columns", [c.strip().strip("`").strip() for c in value.split(",") if c.strip().strip("`").strip()]


def sync_liquid_cluster(dif_spark: SparkSession, df_tbl2sync: Row, df_column_map: Optional[DataFrame] = None, lg: Optional[logging.Logger] = None,
                        sync_rec: Optional[dict] = None) -> bool:
    """
    Make the table's liquid clustering match liquid_cluster_expression. Changes the table only when
    the current clustering differs from the config.

    Rules:
      1. NULL, empty or '_AUTO_' (any case): ALTER TABLE ... CLUSTER BY AUTO, unless automatic clustering
         is already on (fix plan D6: tables without an expression use automatic clustering).
      2. A column list: ALTER TABLE ... CLUSTER BY (`col1`, `col2`, ...), unless the table is already
         clustered by those columns in that order (names compared case-insensitively). When this ALTER
         succeeds, sync_rec["cluster_keys_changed"] is set to True, so housekeeping runs OPTIMIZE FULL
         in this sync only (fix plan 4.1).
    Args:
        dif_spark (SparkSession): Active Spark session
        df_tbl2sync (Row): Row containing table synchronization metadata
        df_column_map (DataFrame): not used; kept for call compatibility
        lg (logging.Logger): logging handle
        sync_rec (dict): optional; receives "cluster_keys_changed"
    Returns:
        bool: True if the clustering matches the config (changed or not), False on error.
    """
    table_name = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
    function_name = inspect.currentframe().f_code.co_name
    query_str = ""
    try:
        mode, columns = parse_liquid_cluster_expression(df_tbl2sync.liquid_cluster_expression)
        if mode == "none":
            mode = "auto"               # D6: no expression means automatic clustering

        current = get_table_clustering(dif_spark, table_name, lg)
        if current is None:
            log_message(lg, "error", f"Function: {function_name} Could not read the clustering of {table_name}")
            return False
        current_auto, current_columns = current

        if mode == "auto":
            if current_auto:
                return True
            query_str = f"ALTER TABLE {table_name} CLUSTER BY AUTO"
        else:
            if not current_auto and [c.lower() for c in current_columns] == [c.lower() for c in columns]:
                return True
            query_str = f"ALTER TABLE {table_name} CLUSTER BY (" + ", ".join(f"`{c}`" for c in columns) + ")"

        if exec_query(dif_spark, {}, query_str, lg) is None:
            return False
        log_message(lg, "info", f"Liquid clustering for {table_name} changed: {query_str}")
        if mode == "columns" and sync_rec is not None:
            sync_rec["cluster_keys_changed"] = True
        return True

    except Exception as err_text:
        log_message(lg, "error", f"Function: {function_name} Query: {query_str} Error: {err_text}")
        return False


def build_where_clause_for_sync(df_tbl2sync: Row, sync_rec: dict, lg: logging.Logger = None) -> str:
    """
    Build a dynamic WHERE clause for SQL queries based on filter and timestamp expressions.
    Args:
        df_tbl2sync (Row): Row containing filter and timestamp expressions
        sync_rec (dict): Dictionary containing timestamp values and load type
        lg (logging.Logger): log file handle
    Returns:
        str: A dynamically built WHERE clause.
    """
    # Start with a default WHERE clause
    where_clause = "WHERE 1=1"
    try:
        # Extract expressions
        filter_expression = df_tbl2sync.filter_expression
        timestamp_expression = df_tbl2sync.timestamp_expression

        # Tokens for timestamp replacement
        tokens = {
            '{_tstmp_token1_}': sync_rec.get("adjusted_target_timestamp1"),
            '{_tstmp_token2_}': sync_rec.get("adjusted_target_timestamp2")
        }

        # Append filter expression if available
        if has_value(filter_expression):
            where_clause += f" and {filter_expression}"

        # Timestamp filter for incremental loads. Every token used in the expression needs a stored value;
        # if one is missing, the filter is skipped and all rows are read (as on the first sync), so no token is
        # left in the SQL (fix plan 5.3). De-dup removes the older copies.
        if has_value(timestamp_expression):
            used = [token for token in tokens if token in timestamp_expression]
            missing = [token for token in used if tokens[token] is None]
            if not used:
                # expression without tokens: applied once any timestamp is stored (unchanged behaviour)
                if any(value is not None for value in tokens.values()):
                    where_clause += f" AND {timestamp_expression}"
            elif not missing:
                for token in used:
                    timestamp_expression = timestamp_expression.replace(token, str(tokens[token]))
                where_clause += f" AND {timestamp_expression}"
            elif missing and len(missing) < len(used):
                log_message(lg, "warning", f"Timestamp filter skipped for {df_tbl2sync.target_table}: no stored value "
                                           f"for {', '.join(missing)}; reading all rows.")
        return where_clause
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        if lg:
            lg.error(f"Function: {function_name} Error: {err_text}")
        else:
            print(f"Function: {function_name} Error: {err_text}")
        return where_clause


def get_source_table_timestamp(dif_spark: SparkSession, jdbc_options: dict, df_tbl2sync: Row, sync_rec: dict, lg: logging.Logger = None) -> bool:
    """
    Retrieves source system timestamps based on a provided timestamp query.

    Args:
        dif_spark (SparkSession): Active Spark session.
        jdbc_options (dict): JDBC options for the source connection.
        df_tbl2sync (Row): Row containing table synchronization metadata.
        sync_rec (dict): Dictionary to store the fetched source timestamps.
        lg (logging.Logger): Logger for logging errors and information.

    Returns:
        bool: True if successful, False otherwise.
    """
    # Prepare the timestamp query
    query_str = df_tbl2sync.timestamp_query.strip()
    try:

        # Append source table if the query ends with 'from'
        if query_str.lower().endswith(" from"):
            query_str += f' {df_tbl2sync.source_schema}."{df_tbl2sync.source_table}"'

        # Execute the query
        df_source = exec_query(dif_spark, jdbc_options, query_str, lg)
        first_row = df_source.head(1)
        if first_row:
            row = first_row[0]
            sync_rec['source_timestamp1'] = str(row[0]) if row[0] is not None else None
            sync_rec['source_timestamp2'] = str(row[1]) if row[1] is not None else None
        else:
            sync_rec['source_timestamp1'] = None
            sync_rec['source_timestamp2'] = None
        return True
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        if lg:
            lg.error(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        else:
            print(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        return False


# Number of recent Delta history entries read for operation metrics (fix plan 4.2). Enough to step over
# commits that predictive optimization or other housekeeping may add between a write and the metrics read.
OPERATION_METRICS_HISTORY_LIMIT = 20


def get_operation_metrics_on_target_table(dif_spark: SparkSession, target_table_name: str, metric_filter: Optional[str] = None, lg: logging.Logger = None) -> dict:
    """
    Retrieves the metrics of the latest matching operation from a Delta table.
    Reads only the most recent OPERATION_METRICS_HISTORY_LIMIT history entries (fix plan 4.2), then takes the
    newest one whose operation matches the filter.
    Args:
        dif_spark (SparkSession): Active Spark session
        target_table_name (str): Name of the Delta table
        metric_filter (str): Optional operation name, e.g. "WRITE" or "DELETE"
        lg (logging.Logger): log file handle
    Returns:
        dict: Dictionary containing the operation metrics of the latest relevant operation, or {} if none matched.
    """
    try:
        if not metric_filter:
            operation_filter = "operation IN ('WRITE', 'CREATE TABLE AS SELECT', 'DELETE', 'MERGE')"
        else:
            operation_filter = f"operation in ('{metric_filter}')"

        # Load Delta Table
        tgt_table_name = DeltaTable.forName(dif_spark, target_table_name)

        # Retrieve the latest operation matching the filter among the most recent history entries
        last_operation = (tgt_table_name.history(OPERATION_METRICS_HISTORY_LIMIT).filter(operation_filter)
                          .orderBy("version", ascending=False).select("operationMetrics").first())
        # Handle case where no matching operation is found
        if last_operation is None:
            return {}
        return last_operation["operationMetrics"]
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        if lg:
            lg.error(f"Function: {function_name} Error: {err_text}")
        else:
            print(f"Function: {function_name} Error: {err_text}")
        return {}


# Delta operations a post_sync_sql statement can produce on the target table (fix plan 5.6).
# INSERT INTO and INSERT OVERWRITE are recorded as WRITE.
POST_SYNC_SQL_OPERATIONS = ["WRITE", "UPDATE", "DELETE", "MERGE"]


def get_latest_table_version(dif_spark: SparkSession, target_table_name: str, lg: logging.Logger = None) -> Optional[int]:
    """
    Latest commit version of a Delta table.
    Args:
        dif_spark (SparkSession): Active Spark session
        target_table_name (str): Name of the Delta table
        lg (logging.Logger): log file handle
    Returns:
        Optional[int]: version, or None if it could not be read
    """
    try:
        row = DeltaTable.forName(dif_spark, target_table_name).history(1).select("version").first()
        return int(row["version"]) if row is not None else None
    except Exception as err_text:
        log_message(lg, "warning", f"Function: get_latest_table_version Table: {target_table_name} Error: {err_text}")
        return None


def get_latest_table_operation(dif_spark: SparkSession, target_table_name: str, operations: List[str],
                               after_version: Optional[int] = None, lg: logging.Logger = None) -> Optional[dict]:
    """
    Newest commit among the last OPERATION_METRICS_HISTORY_LIMIT history entries whose operation is in
    operations and, when after_version is set, whose version is greater than after_version.
    Args:
        dif_spark (SparkSession): Active Spark session
        target_table_name (str): Name of the Delta table
        operations (List[str]): operation names, e.g. ["UPDATE", "DELETE"]
        after_version (int): only commits after this version; None for no limit
        lg (logging.Logger): log file handle
    Returns:
        Optional[dict]: {"version", "operation", "operationMetrics"}, or None if no commit matched
    """
    try:
        names = ", ".join(f"'{op}'" for op in operations)
        history = DeltaTable.forName(dif_spark, target_table_name).history(OPERATION_METRICS_HISTORY_LIMIT) \
            .filter(f"operation IN ({names})")
        if after_version is not None:
            history = history.filter(f"version > {int(after_version)}")
        row = history.orderBy("version", ascending=False).select("version", "operation", "operationMetrics").first()
        if row is None:
            return None
        return {"version": row["version"], "operation": row["operation"], "operationMetrics": row["operationMetrics"]}
    except Exception as err_text:
        log_message(lg, "warning", f"Function: get_latest_table_operation Table: {target_table_name} Error: {err_text}")
        return None


def operation_row_count(operation: str, metrics: dict) -> Optional[int]:
    """
    Rows affected by a Delta operation, from its operation metrics (fix plan 5.6).
    Args:
        operation (str): WRITE, UPDATE, DELETE or MERGE
        metrics (dict): operationMetrics of the commit
    Returns:
        Optional[int]: rows written, updated, deleted, or inserted+updated+deleted for MERGE; None if unknown
    """
    def metric(name):
        value = (metrics or {}).get(name)
        return int(value) if value is not None and str(value).strip() != "" else None
    if operation == "WRITE":
        return metric("numOutputRows")
    if operation == "UPDATE":
        return metric("numUpdatedRows")
    if operation == "DELETE":
        return metric("numDeletedRows")
    if operation == "MERGE":
        parts = [metric(n) for n in ("numTargetRowsInserted", "numTargetRowsUpdated", "numTargetRowsDeleted")]
        return sum(p for p in parts if p is not None) if any(p is not None for p in parts) else None
    return None


# def build_select_list_for_sync(df_column_map: DataFrame) -> str:
#     """
#     Builds a SELECT list combining main and computed columns for SQL queries.
#     The function constructs a comma-separated list of source columns and computed expressions
#     with aliases, suitable for building dynamic SQL SELECT statements.
#     Args:
#         df_column_map (DataFrame): DataFrame containing column mapping information.
#     Returns:
#         str: A comma-separated string of columns for the SELECT list,
#              or an empty string if no columns are available.
#     """
#     # Return empty string if DataFrame is None or empty
#     if df_column_map is None or df_column_map.rdd.isEmpty():
#         return ""
#
#     try:
#         filter_condition = func.col("tgt_column_name").isNotNull() & (func.col("src_column_name").isNotNull())
#         order_by = "tgt_column_position"
#         src_columns = build_column_clause(df_column_map, "src_column_name", None, filter_condition, order_by, "asc",
#                                           "src", "", '"', "Yes")
#
#         filter_condition = func.col("tgt_column_name").isNotNull() & func.col("src_column_expression").isNotNull()
#         # columns in computed_column must be individually quoted if they contain a special character
#         # e.g., "src_column_expression": '(src.MANDT || src.\"/SAPF15/STATUS\")'
#         computed_columns = build_column_clause(df_column_map, "src_column_expression", None, filter_condition, order_by,
#                                                "asc", "", "", '"', "Yes")
#         if src_columns and computed_columns:
#             return f"{src_columns}, {computed_columns}"
#         elif src_columns and not computed_columns:
#             return f"{src_columns}"
#         else:
#             return ""
#     except Exception as err_text:
#         function_name = inspect.currentframe().f_code.co_name
#         print(f"{function_name}: Error: {err_text}")
#         return ""


def run_post_sync_sql(dif_spark: SparkSession, df_tbl2sync: Row, lg: logging.Logger = None) -> bool:
    """
    Run SQL query (optional) after table synchronization completes
    Args:
        dif_spark (SparkSession): Active Spark session
        df_tbl2sync (Row): Row containing table synchronization metadata
        lg (logging.Logger): Logger for logging errors and information
    Returns:
        bool: True if successful, False otherwise.
    """

    ## run post sync sql if any
    target_table_name = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
    try:
        if has_value(df_tbl2sync.post_sync_sql):
            # Metrics come from the target table's first commit after this version (fix plan 5.6), so an
            # earlier de-dup DELETE or batch WRITE is never reported as the post-sync SQL's work.
            version_before = get_latest_table_version(dif_spark, target_table_name, lg)
            start_datetime = datetime.now()
            if exec_query(dif_spark, {}, df_tbl2sync.post_sync_sql, lg) is None:
                return False
            log_message(lg, "info", f"Post-sync SQL for {target_table_name} completed: post_sync_sql_time_in_minutes "
                                    f"{round((datetime.now() - start_datetime).total_seconds() / 60, 2)}")
            operation = get_latest_table_operation(dif_spark, target_table_name, POST_SYNC_SQL_OPERATIONS,
                                                   version_before, lg)
            if operation:
                post_sync_sql_metrics = dict(operation["operationMetrics"] or {})
                post_sync_sql_metrics["operation"] = operation["operation"]
                post_sync_sql_metrics["rows"] = operation_row_count(operation["operation"], post_sync_sql_metrics)
                post_sync_sql_metrics["target_object_name"] = target_table_name  ## to help parse the log
                log_message(lg, "info", f"Post-sync SQL Metrics: {json.dumps(post_sync_sql_metrics, indent=4, sort_keys=True)}")
            else:
                log_message(lg, "info", f"Post-sync SQL for {target_table_name}: no {'/'.join(POST_SYNC_SQL_OPERATIONS)} "
                                        f"commit on the target table.")
        return True
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        if lg:
            lg.error(f"Function: {function_name} Error: {err_text}")
        else:
            print(f"Function: {function_name} Error: {err_text}")
        return False


def sync_table_data(dif_spark: SparkSession, jdbc_options: dict, df_tbl2sync: Row, df_column_map: DataFrame, sync_rec: dict, lg: logging.Logger = None) -> bool:
    """
    Read and write data from a source table to a target table
    Args:
        dif_spark (SparkSession): Active Spark session
        jdbc_options (dict): JDBC options for the source connection
        df_tbl2sync (Row): Row containing table synchronization metadata
        df_column_map (DataFrame): DataFrame containing column mapping information
        sync_rec (dict): Dictionary to store the fetched source timestamps
        lg (logging.Logger): Logger for logging errors and information
    Returns:
        bool: True if successful, False otherwise
    """

    offset_value = 0
    write_end_time = None
    target_table_name = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
    step = "build column lists"     # named in sync_rec["error"] when a step fails (fix plan 2.3)
    try:
        select_column_list = get_src_columns_as_list(df_column_map, "src")
        add_columns = get_src_additional_columns_as_list(df_column_map, "", "asc", '', "Yes")
        if add_columns and add_columns.strip():
            select_column_list += ", " + add_columns.strip()

        where_clause = build_where_clause_for_sync(df_tbl2sync, sync_rec, lg)
        sync_rec['filter_expression'] = where_clause

        pk_key_columns = get_src_pkey_columns_as_list(df_column_map, "src", "asc", '"', "No")
        order_by_clause = f"order by {pk_key_columns}" if len(pk_key_columns) != 0 else ""

        ## override load_type if specified; only 'wipeNload' is supported (fix plan 5.5)
        if df_tbl2sync.load_type == 'wipeNload':
            sync_rec['load_type'] = 'wipeNload'
        elif has_value(df_tbl2sync.load_type):
            log_message(lg, "warning", f"load_type '{df_tbl2sync.load_type}' for {target_table_name} is not supported "
                                       f"and is ignored; the load type is '{sync_rec['load_type']}'. "
                                       f"Set load_type to 'wipeNload' or leave it empty.")
        batch_size = get_batch_size(df_tbl2sync, lg)

        ## get record count from source table
        step = "count source rows"
        query_str = f'select count(*) as record_count from {df_tbl2sync.source_schema}."{df_tbl2sync.source_table}"'
        df_count = exec_query(dif_spark, jdbc_options, query_str, lg, raise_on_error=True)
        row_data = df_count.collect()
        if row_data:
            sync_rec['src_table_record_count'] = row_data[0][0]

        ## partition_expression is not supported (fix plan D4): tables are written unpartitioned; use liquid clustering
        if (df_tbl2sync.partition_expression or "").strip():
            log_message(lg, "warning", f"partition_expression '{df_tbl2sync.partition_expression}' for {target_table_name} "
                                       f"is not supported and is ignored; use liquid_cluster_expression instead.")

        ## time before the first write, from Spark, so de-dup can find the keys loaded in this run
        step = "read load start time"
        df_now = exec_query(dif_spark, {}, "select unix_micros(current_timestamp()) as now_micros", lg, raise_on_error=True)
        sync_rec['load_start_utc_micros'] = int(df_now.collect()[0][0])

        ## truncate target table to wipe and load data; a failed truncate stops the table before any rows are written
        if sync_rec['load_type'] == 'wipeNload':
            step = "truncate target table"
            trunc_query = f"truncate table {target_table_name}"
            exec_query(dif_spark, {}, trunc_query, lg, raise_on_error=True)

        ## start read loop
        read_count = batch_size
        while read_count == batch_size and sync_rec['load_type'] in ('wipeNload', 'append'):
            limit_clause = f'limit {batch_size} offset {offset_value} '
            read_query = f'select {select_column_list} from {df_tbl2sync.source_schema}."{df_tbl2sync.source_table}" as src ' + \
                         f'{where_clause} ' + \
                         f'{order_by_clause} ' + \
                         f'{limit_clause}'
##            print(f"LOAD TYPE: {sync_rec['load_type']}, READ QUERY: {read_query}")

            read_start_time = datetime.now().isoformat()
            if sync_rec['sync_start_time'] is None:
                sync_rec['sync_start_time'] = read_start_time

            ## read data from source table
            step = f"read source rows at offset {offset_value}"
            df_source = exec_query(dif_spark, jdbc_options, read_query, lg, raise_on_error=True)

            if read_count > 0:
                step = f"write rows at offset {offset_value}"
                df_source.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(target_table_name)

                write_end_time = datetime.now().isoformat()
                ## metrics of the batch just written: latest WRITE among recent history entries (fix plan 4.2)
                step = f"read write metrics at offset {offset_value}"
                operation_metrics = get_operation_metrics_on_target_table(dif_spark, target_table_name, "WRITE", lg)
                if "numOutputRows" not in operation_metrics:
                    raise RuntimeError(f"No WRITE operation with numOutputRows in the last "
                                       f"{OPERATION_METRICS_HISTORY_LIMIT} history entries of {target_table_name}")

                ## update insert count
                inserted_count = int(operation_metrics["numOutputRows"])
                read_count = inserted_count
                sync_rec['records_read'] += read_count
                sync_rec['records_inserted'] += inserted_count

                batch_duration_in_minutes = round((datetime.fromisoformat(write_end_time) - datetime.fromisoformat(read_start_time)).total_seconds() / 60, 2)

                log_record = f"\nSource Object Name: {sync_rec['source_object_name']}\nTarget Object Name: {sync_rec['target_object_name']}\nLoad Type: {sync_rec['load_type']}\nFilter Expression: {sync_rec['filter_expression']}\nTimestamp Adjustment in Minutes: {df_tbl2sync.timestamp_adjustment_minutes}\nDeltaTable Timestamp1: {sync_rec['target_timestamp1']}\nAdjusted DeltaTable Timestamp1: {sync_rec['adjusted_target_timestamp1']}\nDeltaTable Timestamp2: {sync_rec['target_timestamp2']}\nAdjusted DeltaTable Timestamp2: {sync_rec['adjusted_target_timestamp2']}\nBatch Size: {batch_size}\nOffset Value: {offset_value}\nRead Start: {read_start_time}\nWrite End: {write_end_time}\nDuration in Minutes: {batch_duration_in_minutes}\nRecords Read: {read_count}\nOperation Metrics: " + json.dumps(operation_metrics, indent=4, sort_keys=True)
                log_message(lg, "info", log_record)
                offset_value += read_count

        if write_end_time:
            sync_rec['sync_end_time'] = write_end_time
            sync_rec['sync_time_in_minutes'] = round((datetime.fromisoformat(sync_rec['sync_end_time']) - datetime.fromisoformat(sync_rec['sync_start_time'])).total_seconds() / 60, 2)
        return True
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        sync_rec['error'] = f"{function_name} ({step}): {err_text}"
        log_message(lg, "error", f"Function: {function_name} Step: {step} Error: {err_text}")
        return False


def load_data_from_source_system(dif_spark: SparkSession, jdbc_options: dict, df_tbl2sync: Row, sync_rec: dict, lg: logging.Logger = None) -> bool:
    """
    Wrapper function to load data from source table to target table
    Args:
        dif_spark (SparkSession): Active Spark session.
        jdbc_options (dict): JDBC options for the source connection.
        df_tbl2sync (Row): Row containing table synchronization metadata.
        sync_rec (dict): Dictionary to store the fetched source timestamps.
        lg (logging.Logger): Logger for logging errors and information.
    Returns:
        bool: True if successful, False otherwise.
    """
    df_src = None
    df_tgt = None
    df_column_map = None
    success = False
    step = ""
    try:
        # Load metadata for source table
        step = "load source table columns"
        df_src = load_source_table_columns(dif_spark, jdbc_options, df_tbl2sync, lg)
        if not df_src:
            return False

        # Check and create target table if needed
        step = "check and create target table"
        is_table_created = check_and_create_target_table(dif_spark, jdbc_options, df_tbl2sync, df_src, sync_rec, lg)
        if is_table_created == 'No':
            return False

        # Load target table columns
        step = "load target table columns"
        df_tgt = load_target_table_columns(dif_spark, df_tbl2sync, lg)
        if df_tgt is None:
            return False  # Return None if the target table does not exist

        # add audit columns to target data frame
        step = "join audit columns"
        # explicit schema: inference fails on keys that are null in every entry (fix plan 3.4)
        audit_cols = json.loads(df_tbl2sync.audit_columns)
        df_audit = dif_spark.createDataFrame([(a["tgt_column"], a["dml_action"]) for a in audit_cols],
                                             "tgt_column string, dml_action string")
        df_tgt = (
            df_tgt
            .join(df_audit.select("tgt_column", "dml_action"),  # only include needed column(s)
                  df_tgt["tgt_column_name"] == df_audit["tgt_column"],
                  "left")
            .drop(df_audit["tgt_column"])  # optional: remove duplicate join key
        )

        # Build a column map of source and target columns
        step = "build column map"
        df_column_map = build_column_map(df_tbl2sync, df_src, df_tgt, lg)
        if df_column_map is None:
            return False

        step = "read target timestamps"
        if not get_target_table_timestamp(dif_spark, df_tbl2sync, sync_rec, lg):
            return False

        ## read current timestamps from source system
        step = "read source timestamps"
        if has_value(df_tbl2sync.timestamp_query):
            if not get_source_table_timestamp(dif_spark, jdbc_options, df_tbl2sync, sync_rec, lg):
                return False

        ## sync data
        step = "sync table data"
        if not sync_table_data(dif_spark, jdbc_options, df_tbl2sync, df_column_map, sync_rec, lg):
            return False

        ## update timestamps
        step = "write timestamps"
        if is_incremental(df_tbl2sync):
            if not write_timestamp_value(dif_spark, df_tbl2sync, sync_rec, lg):
                return False

        step = "sync liquid cluster"
        sync_liquid_cluster(dif_spark, df_tbl2sync, df_column_map, lg, sync_rec)

        step = "dedup target table"
        if not dedup_target_table(dif_spark, df_tbl2sync, df_column_map, lg, sync_rec):
            return False

        step = "post-sync sql"
        if has_value(df_tbl2sync.post_sync_sql):
            run_post_sync_sql(dif_spark, df_tbl2sync, lg)

        ## get record count from target table
        step = "count target rows"
        query_str = f"select count(*) as record_count from {df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
        df_count = exec_query(dif_spark, {}, query_str, lg, raise_on_error=True)
        row_data = df_count.collect()
        if row_data:
            sync_rec['tgt_table_record_count'] = row_data[0][0]

        success = True
        return True
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        sync_rec["error"] = f"{step}: {err_text}"
        log_message(lg, "error", f"Function: {function_name} Step: {step} Error: {err_text}")
        return False
    finally:
        # Log the Sync Summary for every table, failed ones included, so the log parser can report them
        if not success and not sync_rec.get("error"):
            sync_rec["error"] = f"Failed at step: {step}"
        sync_summary = "Sync Summary: " + json.dumps(sync_rec, indent=4, sort_keys=True, default=str)
        log_message(lg, "info" if success else "error", sync_summary)
        df_src.unpersist() if df_src else None
        df_tgt.unpersist() if df_tgt else None
        df_column_map.unpersist() if df_column_map else None


def setup_logging(logtype: str, logfile_prefix: str, log_dir: str, fq_log_filename: str) -> Union[
    tuple[None, None], tuple[Logger, Union[FileHandler, Handler]]]:
    """
    Set up logging for a Databricks pipeline.
    Args:
        logtype (str): Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
        logfile_prefix (str): Prefix for the log file name
        log_dir (str): directory of log file
        fq_log_filename (str): fully qualified log file name
    Returns:
        tuple: Logger instance and FileHandler
    """
    try:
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
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        print(f"Function: {function_name} Error: {err_text}")
        return None, None


def validate_source_system_table_data(json_str: str, lg: logging.Logger = None):
    """
    Validate if the provided JSON string can be parsed.
    Args:
        json_str (str): JSON string to be validated.
        lg (logging.Logger): Logger for logging errors.
    Returns:
        Union[str, Exception]:
            - Returns an empty string "" if validation passes.
            - Returns the Exception object if a parsing error occurs.
    """
    try:
        # Validate JSON only if json_str is provided
        if json_str:
            json.loads(json_str)
        return ""  # No errors found
    except json.JSONDecodeError as err_text:
        function_name = inspect.currentframe().f_code.co_name
        if lg:
            lg.error(f"Function: {function_name} Error: {err_text}")
        else:
            print(f"Function: {function_name} Error: {err_text}")
        return err_text
    except TypeError as err_text:
        function_name = inspect.currentframe().f_code.co_name
        if lg:
            lg.error(f"Function: {function_name} Error: {err_text}")
        else:
            print(f"Function: {function_name} Error: {err_text}")
        return err_text


def validate_audit_columns(json_str: Optional[str]) -> str:
    """
    Check the source_system.audit_columns config value (fix plan 3.4). It must be a non-empty JSON list of
    objects, and each object needs non-empty string values for "tgt_column" and "dml_action".
    Args:
        json_str (str): audit_columns config value
    Returns:
        str: "" when valid, otherwise a description of the problem
    """
    if json_str is None or not str(json_str).strip():
        return "audit_columns is empty; at least one audit column is required"
    try:
        specs = json.loads(json_str)
    except (json.JSONDecodeError, TypeError) as err_text:
        return f"audit_columns is not valid JSON: {err_text}"
    if not isinstance(specs, list) or not specs:
        return "audit_columns must be a non-empty JSON list"
    for position, spec in enumerate(specs, start=1):
        if not isinstance(spec, dict):
            return f"audit_columns entry {position} is not a JSON object"
        for key in ("tgt_column", "dml_action"):
            value = spec.get(key)
            if not isinstance(value, str) or not value.strip():
                return f"audit_columns entry {position} has no '{key}'"
    return ""


def vacuum_and_optimize(dif_spark, df_tbl2sync: Row, lg: logging.Logger = None, sync_rec: Optional[dict] = None) -> bool:
    """
    Executes housekeeping tasks (OPTIMIZE and VACUUM) on the specified table.
    OPTIMIZE FULL reclusters every record, so it runs only in the sync where sync_liquid_cluster changed
    the cluster keys (sync_rec["cluster_keys_changed"]). Otherwise plain OPTIMIZE runs, which clusters only
    data that is not yet clustered (fix plan 4.1).
    Args:
        dif_spark (SparkSession): Active Spark session
        df_tbl2sync (Row): Row containing table synchronization metadata
        lg (logging.Logger): Logger for logging task status and errors
        sync_rec (dict): optional; "cluster_keys_changed" selects OPTIMIZE FULL
    Returns:
        bool: True if tasks completed successfully, False otherwise
    """
    target_table_name = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
    function_name = inspect.currentframe().f_code.co_name
    keys_changed = bool(sync_rec and sync_rec.get("cluster_keys_changed"))
    all_ok = True

    def run_step(label: str, query: str, metric: str) -> bool:
        # A housekeeping failure is logged as a warning and does not fail the table (fix plan D7)
        start = datetime.now()
        try:
            dif_spark.sql(query)
        except Exception as err_text:
            log_message(lg, "warning", f"Function: {function_name} Query: {query} Warning: {label} failed: {err_text}")
            return False
        log_message(lg, "info", f"{label} for {target_table_name} completed: {metric} "
                                f"{round((datetime.now() - start).total_seconds() / 60, 2)}")
        return True

    query_str = df_tbl2sync.target_table_exists_query.format(target_catalog=df_tbl2sync.target_catalog,
                                                             target_schema=df_tbl2sync.target_schema,
                                                             target_table=df_tbl2sync.target_table)
    if target_object_exists(dif_spark, query_str, lg) != 1:
        return True

    full = " FULL" if keys_changed else ""
    if keys_changed:
        log_message(lg, "info", f"Cluster keys of {target_table_name} changed in this sync: running OPTIMIZE FULL")
    all_ok &= run_step("OPTIMIZE", f"OPTIMIZE {target_table_name}{full}", "optimize_time_in_minutes")
    all_ok &= run_step("VACUUM", f"VACUUM {target_table_name} RETAIN 24 HOURS", "vacuum_time_in_minutes")
    return all_ok


def get_insert_timestamp_column(df_column_map: DataFrame, quote_char: str = '`') -> str:
    """
    Name of the audit column set when a row is inserted (first audit column whose dml_action includes "insert",
    by target column position), e.g. `zdtim_created_utc`.
    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.
        quote_char (str): character used to quote the column name
    Returns:
        str: quoted column name, or "" if there is no such audit column
    """
    filter_by = func.col("src_column_name").isNull() & func.col("tgt_column_name").isNotNull() & \
        func.col("dml_action").rlike(r"\binsert\b")
    rows = df_column_map.filter(filter_by).orderBy(func.col("tgt_column_position")).select("tgt_column_name").collect()
    return f"{quote_char}{rows[0]['tgt_column_name']}{quote_char}" if rows else ""


def get_tgt_pkey_column_names(df_column_map: DataFrame) -> List[str]:
    """
    Target primary key column names in key order (same filter as get_tgt_pkey_columns_as_list).
    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.
    Returns:
        List[str]: column names without quotes; empty if the table has no primary key
    """
    filter_by = func.col("src_column_name").isNotNull() & func.col("tgt_pk_column_name").isNotNull()
    rows = df_column_map.filter(filter_by).orderBy(func.col("tgt_pk_column_position")).select("tgt_pk_column_name").collect()
    return [row["tgt_pk_column_name"] for row in rows]


def build_dedup_queries(target_table_name: str, dup_view_name: str, pk_column_names: List[str], ts_column: str,
                        load_start_utc_micros: Optional[int]) -> dict:
    """
    Build the SQL statements used by dedup_target_table.

    A key is a duplicate when it has more than one row. For each duplicate key the copies older than the newest
    copy (by ts_column) are deleted. Copies that share the newest timestamp are kept and counted as ties, so a
    key never loses all its rows. When load_start_utc_micros is set, only keys with a row inserted at or after it
    (keys loaded in this run) are checked.
    Args:
        target_table_name (str): fully qualified target table name
        dup_view_name (str): name of the temporary view
        pk_column_names (List[str]): primary key column names without quotes, in key order
        ts_column (str): quoted insert timestamp column, e.g. "`zdtim_created_utc`"
        load_start_utc_micros (int): Spark current_timestamp() in microseconds before the first write, or None
    Returns:
        dict: "view", "stats" and "delete" SQL statements
    """
    quoted = [f"`{c}`" for c in pk_column_names]
    pk_list = ", ".join(quoted)
    tgt_pk_list = ", ".join(f"tgt.{c}" for c in quoted)

    def join(left: str, right: str) -> str:
        return " AND ".join(f"{left}.{c} = {right}.{c}" for c in quoted)

    loaded_keys_filter = ""
    if load_start_utc_micros is not None:
        loaded_keys_filter = f"""
        WHERE EXISTS (
            SELECT 1 FROM {target_table_name} AS new
            WHERE unix_micros(new.{ts_column}) >= {int(load_start_utc_micros)}
              AND {join("tgt", "new")}
        )"""
    view = f"""
        CREATE OR REPLACE TEMPORARY VIEW {dup_view_name} AS
        SELECT {tgt_pk_list}, tgt.{ts_column} AS dif_row_ts,
               max(tgt.{ts_column}) OVER (PARTITION BY {tgt_pk_list}) AS dif_max_ts,
               count(*) OVER (PARTITION BY {tgt_pk_list}) AS dif_copies
        FROM {target_table_name} AS tgt{loaded_keys_filter}
    """
    stats = f"""
        SELECT
            count_if(dif_copies > 1 AND dif_row_ts < dif_max_ts) AS rows_to_delete,
            (SELECT count(*) FROM (
                SELECT {pk_list} FROM {dup_view_name}
                WHERE dif_copies > 1 AND dif_row_ts = dif_max_ts
                GROUP BY {pk_list} HAVING count(*) > 1)) AS tied_keys
        FROM {dup_view_name}
    """
    delete = f"""
        DELETE FROM {target_table_name} AS tgt
        WHERE EXISTS (
            SELECT 1 FROM {dup_view_name} AS dup
            WHERE {join("tgt", "dup")}
              AND dup.dif_copies > 1
              AND tgt.{ts_column} < dup.dif_max_ts
        )
    """
    return {"view": view, "stats": stats, "delete": delete}


def dedup_target_table(dif_spark: SparkSession, df_tbl2sync: Row, df_column_map, lg: logging.Logger = None,
                       sync_rec: Optional[dict] = None) -> bool:
    """
    Remove duplicate rows by primary key from the target table, keeping the newest copy of each key.
    Only keys loaded in this run are checked when sync_rec["load_start_utc_micros"] is set. Copies that share the
    newest timestamp are kept and logged as ties (see build_dedup_queries).
    Args:
        dif_spark (SparkSession): Active Spark session
        df_tbl2sync (Row): Row containing table synchronization metadata
        df_column_map (DataFrame): DataFrame containing column mapping information.
        lg (logging.Logger): Logger for logging task status and errors
        sync_rec (dict): sync record; read: records_inserted, load_start_utc_micros; written: dedup_rows_deleted, dedup_tied_keys
    Returns:
        bool: True if deduplication was successful or not needed, False otherwise
    """
    query_str = ""
    target_table_name = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
    dup_view_name = f"dif_dupkeys_{re.sub(r'[^0-9A-Za-z_]', '_', df_tbl2sync.target_table)}"
    sync_rec = sync_rec if sync_rec is not None else {}
    try:
        pk_column_names = get_tgt_pkey_column_names(df_column_map)
        if not pk_column_names:
            log_message(lg, "info", f"No primary key columns exist for table {target_table_name} for deduplication.")
            return True  # No keys to deduplicate on

        ts_column = get_insert_timestamp_column(df_column_map)
        if not ts_column:
            log_message(lg, "warning", f"No insert audit column for table {target_table_name}; deduplication skipped.")
            return True

        if sync_rec.get("load_start_utc_micros") is not None and not sync_rec.get("records_inserted"):
            log_message(lg, "info", f"No rows loaded into {target_table_name} in this run; deduplication skipped.")
            return True

        # "tgt" is the table being deduped, "dup" is the view of rows for the checked keys
        queries = build_dedup_queries(target_table_name, dup_view_name, pk_column_names, ts_column,
                                      sync_rec.get("load_start_utc_micros"))

        start_datetime = datetime.now()
        log_message(lg, "info", f"Deduplication for {target_table_name} started.")

        # Step 1: view of the rows for the keys to check
        query_str = queries["view"]
        exec_query(dif_spark, {}, query_str, lg, raise_on_error=True)

        # Step 2: count rows to delete and tied keys
        query_str = queries["stats"]
        row = exec_query(dif_spark, {}, query_str, lg, raise_on_error=True).first()
        rows_to_delete = int(row["rows_to_delete"] or 0) if row is not None else 0
        tied_keys = int(row["tied_keys"] or 0) if row is not None else 0
        sync_rec["dedup_tied_keys"] = tied_keys
        if tied_keys:
            log_message(lg, "warning", f"Deduplication for {target_table_name}: {tied_keys} key(s) have more than one "
                                       f"copy with the same newest {ts_column}; those copies are kept.")

        # Step 3: delete the older copies
        if rows_to_delete > 0:
            query_str = queries["delete"]
            exec_query(dif_spark, {}, query_str, lg, raise_on_error=True)
            operation_metrics = get_operation_metrics_on_target_table(dif_spark, target_table_name, "DELETE", lg)
            sync_rec["dedup_rows_deleted"] = int(operation_metrics.get("numDeletedRows", rows_to_delete) or 0)
            if operation_metrics:
                dedup_metrics = operation_metrics.copy()
                dedup_metrics["target_object_name"] = target_table_name  ## to help parse the log
                log_message(lg, "info", f"Deduplication Metrics: {json.dumps(dedup_metrics, indent=4, sort_keys=True)}")
        else:
            sync_rec["dedup_rows_deleted"] = 0
            log_message(lg, "info", f"Nothing to dedup in {target_table_name}.")

        # Step 4: drop the view
        query_str = f"DROP VIEW IF EXISTS {dup_view_name}"
        exec_query(dif_spark, {}, query_str, lg)
        log_message(lg, "info", f"Deduplication for {target_table_name} completed: dedup_time_in_minutes "
                                f"{round((datetime.now() - start_datetime).total_seconds() / 60, 2)}")
        return True
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        log_message(lg, "error", f"Function: {function_name} Query: {query_str} Error: {err_text}")
        return False


def extract_sync_log_segments(log_path: str, log_regex_pattern: dict) -> list[str]:
    """
    Extracts log messages between "Sync started for table" and "Sync completed for table"
    Args:
        log_path (str): logfile path and name
        log_regex_pattern (dict): A dictionary of pre-defined regex patterns used in the log file
    Returns:
        list: A list of strings that match log_regex_pattern
    """
    segments = []
    current = []
    in_block = False

    with open(log_path, "r", encoding="utf-8") as f:
        for line in f:
            if log_regex_pattern.get('sync_start') in line:
                if in_block:
                    # previous table never logged "Sync completed" (it failed): keep its segment and continue
                    segments.append("".join(current))
                in_block = True
                current = [line]
            elif log_regex_pattern.get('sync_end') in line and in_block:
                current.append(line)
                segments.append("".join(current))
                in_block = False
                current = []
            elif in_block:
                current.append(line)

    # last table never logged "Sync completed" (it failed)
    if in_block and current:
        segments.append("".join(current))

    return segments


def extract_json_after(segment: str, label: str) -> Optional[dict]:
    """
    Decode the JSON object that follows the first occurrence of label in segment.
    Uses a JSON decoder rather than a regex, so braces inside string values (for example in error text) are handled.
    Args:
        segment (str): log segment
        label (str): text that precedes the JSON object, e.g. "Sync Summary:"
    Returns:
        Optional[dict]: decoded object, or None if the label is missing or the JSON is invalid
    """
    pos = segment.find(label)
    if pos < 0:
        return None
    start = segment.find("{", pos + len(label))
    if start < 0:
        return None
    try:
        obj, _ = json.JSONDecoder().raw_decode(segment, start)
        return obj if isinstance(obj, dict) else None
    except json.JSONDecodeError:
        return None


def parse_sync_log_segment(segment: str, log_regex_pattern: dict) -> dict:
    """
    Parses the extracted log segment for pre-defined patterns and assembles a dictionary of pre-defined strings containing metrics
    Args:
        segment (str): segment from the log file pertaining to a table
        log_regex_pattern (dict): A dictionary of pre-defined regex patterns used in the log file
    Returns:
        dict: A dictionary of strings containing pre-defined metrics
    """
    row = {}
    # Table name
    table_match = re.search(rf"{re.escape(log_regex_pattern.get('sync_start'))} ([\w\.]+)", segment)
    table = table_match.group(1) if table_match else None
    row["Target Table"] = table
    row["Sync Status"] = "completed" if log_regex_pattern.get('sync_end') in segment else "failed"

    # Sync Summary
    sync = extract_json_after(segment, "Sync Summary:")
    if sync:
        row.update({
            "Target Table": sync.get("target_object_name") or table,
            "Target Timestamp1": sync.get("target_timestamp1"),
            "Target Timestamp2": sync.get("target_timestamp2"),
            "Target Adjusted Timestamp1": sync.get("adjusted_target_timestamp1"),
            "Target Adjusted Timestamp2": sync.get("adjusted_target_timestamp2"),
            "Error": sync.get("error"),
            "Filter Expression": sync.get("filter_expression"),
            "Load Type": sync.get("load_type"),
            "Records Deleted": sync.get("records_deleted"),
            "Records Inserted": sync.get("records_inserted"),
            "Records Read": sync.get("records_read"),
            "Records Updated": sync.get("records_updated"),
            "Source Table": sync.get("source_object_name"),
            "Source Timestamp1": sync.get("source_timestamp1"),
            "Source Timestamp2": sync.get("source_timestamp2"),
            "Sync Time (min)": sync.get("sync_time_in_minutes"),
            "Source Table Record Count": sync.get("src_table_record_count"),
            "Target Table Record Count": sync.get("tgt_table_record_count"),
        })

    # Times
    opt_re = log_regex_pattern.get('optimize_time_re')
    if opt_re:
        opt = opt_re.search(segment)
        if opt:
            try:
                row["Optimize Time (min)"] = float(opt.group(2))
            except (ValueError, IndexError):
                row["Optimize Time (min)"] = None
        else:
            row["Optimize Time (min)"] = None

    vac_re = log_regex_pattern.get('vacuum_time_re')
    if vac_re:
        vac = vac_re.search(segment)
        if vac:
            try:
                row["Vacuum Time (min)"] = float(vac.group(2))
            except (ValueError, IndexError):
                row["Vacuum Time (min)"] = None
        else:
            row["Vacuum Time (min)"] = None

    dedup_re = log_regex_pattern.get('dedup_time_re')
    if dedup_re:
        dedup = dedup_re.search(segment)
        if dedup:
            try:
                row["Dedup Time (min)"] = float(dedup.group(2))
            except (ValueError, IndexError):
                row["Dedup Time (min)"] = None
        else:
                row["Dedup Time (min)"] = None

    post_sync_sql_re = log_regex_pattern.get('post_sync_sql_time_re')
    if post_sync_sql_re:
        post_sync_sql = post_sync_sql_re.search(segment)
        if post_sync_sql:
            try:
                row["Post-sync SQL Time (min)"] = float(post_sync_sql.group(2))
            except (ValueError, IndexError):
                row["Post-sync SQL Time (min)"] = None
        else:
            row["Post-sync SQL Time (min)"] = None

    # Deduplication Metrics
    dedup = extract_json_after(segment, "Deduplication Metrics:")
    if dedup:
        row["Deduplicated Rows"] = dedup.get("numDeletedRows")

    # Post-sync SQL Metrics
    post_sync = extract_json_after(segment, "Post-sync SQL Metrics:")
    if post_sync:
        # "rows" matches the operation (fix plan 5.6); older logs only have numDeletedRows
        row["Post-sync SQL Operation"] = post_sync.get("operation")
        row["Post-sync SQL Rows"] = post_sync.get("rows", post_sync.get("numDeletedRows"))

    return row


def format_sync_log_metrics_df(df: pd.DataFrame) -> pd.DataFrame:
    """
    Formats integer and float columns in the dataframe
    Args:
        df (pd.Dataframe): A pandas dataframe
    Returns:
        df: A pandas dataframe
    """
    number_cols = [
        "Records Read", "Records Inserted", "Records Updated",
        "Records Deleted", "Deduplicated Rows", "Source Table Record Count", "Target Table Record Count",
        "Post-sync SQL Rows"
    ]
    time_cols = [
        "Sync Time (min)", "Dedup Time (min)",
        "Optimize Time (min)", "Vacuum Time (min)", "Post-sync SQL Time (min)"    # post-sync: fix plan 5.8
    ]

    for col in number_cols:
        if col in df.columns:
            df[col] = df[col].apply(lambda x: f"{int(x):,}" if pd.notnull(x) else "")

    for col in time_cols:
        if col in df.columns:
            df[col] = df[col].apply(lambda x: f"{x:.2f}" if pd.notnull(x) else "")

    return df


def parse_sync_log(log_path: str, format_output: bool = True) -> pd.DataFrame:
    """
    Primary function that reads the log file, parses it and extracts a pre-defined set of metrics into a pandas dataframe
    Args:
        log_path (str): Full path and name of log file
        format_output (bool, optional): If true, formats the output
    Returns:
        df: A pandas dataframe
    """
    # logfile regex patterns
    log_regex_pattern = {
    "sync_start": "Sync started for table:",
    "sync_end": "Sync completed for table:",
    "dedup_time_re": re.compile(r"Deduplication for ([\w\.]+) completed: dedup_time_in_minutes (\d+\.\d+)"),
    "optimize_time_re": re.compile(r"OPTIMIZE for ([\w\.]+) completed: optimize_time_in_minutes (\d+\.\d+)"),
    "vacuum_time_re": re.compile(r"VACUUM for ([\w\.]+) completed: vacuum_time_in_minutes (\d+\.\d+)"),
    "post_sync_sql_time_re": re.compile(r"Post-sync SQL for ([\w\.]+) completed: post_sync_sql_time_in_minutes (\d+\.\d+)")
}
    log_segments = extract_sync_log_segments(log_path, log_regex_pattern)
    parsed_rows = [parse_sync_log_segment(log_seg, log_regex_pattern) for log_seg in log_segments]
    df = pd.DataFrame(parsed_rows)
    return format_sync_log_metrics_df(df) if format_output else df


def upload_logfile_to_s3(logfilename: str, s3bucket: str, s3filepath_name: str):
    """
    Upload the log file to an S3 bucket.
    Args:
        logfilename (str): Full path and name of log file to upload
        s3bucket (str): S3 bucket name
        s3filepath_name (str): name of file in S3 bucket
    """
    try:
        s3_client = boto3.client("s3")
        s3_client.upload_file(logfilename, s3bucket, s3filepath_name)
        print(f"Log file uploaded to S3: s3://{s3bucket}/{s3filepath_name}")
    except Exception as err_text:
        print(f"Error uploading log to S3: {err_text}")


def download_logfile_from_s3(logfilename: str, s3bucket: str, s3filepath_name: str):
    """
    Download the log file from an S3 bucket.
    Args:
        logfilename (str): Full path and name of log file to upload
        s3bucket (str): S3 bucket name
        s3filepath_name (str): name of file in S3 bucket
    """
    try:
        s3_client = boto3.client('s3')
        s3_client.download_file(s3bucket, s3filepath_name, logfilename)
        print(f"File downloaded to {logfilename}")
    except Exception as err_text:
        print(f"Error uploading log to S3: {err_text}")


def sync_sap_data_to_raw(dif_spark, catalog_name, source_type, source_system, data_sync_category, data_sync_frequency):
    """
    Synchronizes SAP data to raw storage.
    Args:
        dif_spark (SparkSession): Active Spark session
        catalog_name (str): Catalog name
        source_type (str): Source type identifier
        source_system (str): Source system identifier
        data_sync_category (str): Data sync category
        data_sync_frequency (str): Data sync frequency
    Returns:
        bool: True if every table synced, False if any table failed or the run could not start.
              A failed table does not stop the remaining tables.
    """
    # Prepare scope and logging
    lg = None
    failed_tables = []
    file_handler = None  # Initialize here to handle exceptions in setup_logging
    s3bucket_log_path = None
    mount_point = "/tmp"
    scope_name = f"{source_type}-{source_system}"
    log_dir = f"/dbfs{mount_point}/{source_type}_{source_system}"
    logfile_prefix = f"{source_system}_to_databricks_{data_sync_category}_{data_sync_frequency}"
    file_date = datetime.now().strftime("%Y%m%d_%H%M")
    log_filename = f"{logfile_prefix}_{file_date}.log"
    fq_log_filename = f"{log_dir}/{log_filename}"
    s3logfilename = f"{source_type}_{source_system}/{log_filename}"

    try:
        # Get JDBC options for the source system
        jdbc_options = get_source_system_option(scope_name)

        # Initialize sync collection
        df_sync_collection = source_system_init(dif_spark, catalog_name, source_type,
                                                source_system, data_sync_category,
                                                data_sync_frequency)
        if not df_sync_collection:
            function_name = inspect.currentframe().f_code.co_name
            print(f"{function_name}: No tables found for synchronization.")
            return False

        df_tbl2sync = df_sync_collection[0]
        s3bucket_log_path = df_tbl2sync.s3bucket_log_path

        # Setup logging
        lg, file_handler = setup_logging('INFO', logfile_prefix, log_dir, fq_log_filename)
        if lg is None:
            function_name = inspect.currentframe().f_code.co_name
            print(f"{function_name}: Logging could not be set up for {fq_log_filename}.")
            return False

        # Validate audit_columns once for the run (fix plan 3.4); every table needs it
        audit_columns_error = validate_audit_columns(getattr(df_tbl2sync, "audit_columns", None))
        if audit_columns_error:
            lg.error(f"Invalid source_system.audit_columns for SourceSystem {source_system}: {audit_columns_error}. No tables were synced.")
            return False

        # Validate other JSON fields
        for field_name in ['special_character_substitution']:
            json_data = getattr(df_tbl2sync, field_name, None)
            if json_data and validate_source_system_table_data(json_data, lg) != "":
                lg.error(f"Invalid JSON in field: {field_name}")
                return False

        lg.info(f"Data sync started for SourceType: {source_type}, SourceSystem: {source_system}, Category: {data_sync_category}, Frequency: {data_sync_frequency}")

        # Process each table in the sync collection
        for df_tbl2sync in df_sync_collection:
            table_identifier = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
            lg.info(f"Sync started for table: {table_identifier}")
            print(f"Sync started for table: {table_identifier}")

            sync_rec = init_sync_rec(df_tbl2sync)

            # Validate computed columns JSON if available
            if df_tbl2sync.computed_column and validate_source_system_table_data(df_tbl2sync.computed_column, lg):
                lg.error(f"Invalid computed column JSON for table: {table_identifier}")
                sync_rec["error"] = "Invalid computed_column JSON"
                lg.error("Sync Summary: " + json.dumps(sync_rec, indent=4, sort_keys=True, default=str))
                failed_tables.append(table_identifier)
                continue  # Skip this table and move to the next

            # Load data from source system
            if not load_data_from_source_system(dif_spark, jdbc_options, df_tbl2sync, sync_rec, lg):
                lg.error(f"Sync Error: Failed to sync data to target table: {table_identifier}")
                failed_tables.append(table_identifier)
            else:
                # Housekeeping after the load, de-dup and post-sync SQL, only when they succeeded (fix plan D7).
                # A failure is a warning, not a table failure. It runs before "Sync completed" so its timings
                # stay in the table's log segment.
                if not vacuum_and_optimize(dif_spark, df_tbl2sync, lg, sync_rec):
                    lg.warning(f"Housekeeping (OPTIMIZE/VACUUM) did not complete for table: {table_identifier}")
                lg.info(f"Sync completed for table: {table_identifier}")

        lg.info(f"Data sync completed for SourceType: {source_type}, SourceSystem: {source_system}, Category: {data_sync_category}, Frequency: {data_sync_frequency}. Tables: {len(df_sync_collection)}, failed: {len(failed_tables)}")
        if failed_tables:
            lg.error(f"Failed tables: {', '.join(failed_tables)}")
            return False
        return True
    except Exception as e:
        function_name = inspect.currentframe().f_code.co_name
        log_message(lg, "error", f"{function_name}: Error during sync process: {e}")
        return False

    finally:
        # Ensure log file is closed and uploaded to S3, then print the parsed run summary.
        # Only when logging was set up; otherwise the original return value or exception is kept.
        if file_handler:
            file_handler.close()
            lg.removeHandler(file_handler)
            if s3bucket_log_path:
                upload_logfile_to_s3(file_handler.baseFilename, s3bucket_log_path, s3logfilename)
            try:
                df = parse_sync_log(file_handler.baseFilename)
                print(df.to_csv(sep=';', index=False))
            except Exception as err_text:
                print(f"Could not parse log file {file_handler.baseFilename}: {err_text}")


def get_src_columns_as_list(df_column_map: DataFrame, prefix: str, default_order: str = "asc", quote_char: str = '"', aliasing: str = "No")-> str:
    """
    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.
        prefix (str): column prefix, if any
        default_order: sort order
        quote_char: character used to quote column names
        aliasing: alias column names (Yes/No)
    Returns:
        str: a comma separated list of column names
    """
    filter_condition = func.col("src_column_name").isNotNull() & func.col("tgt_column_name").isNotNull() & func.col("src_column_expression").isNull()
    col_to_order = "src_column_position"
    src_columns = build_column_clause(df_column_map, "src_column_name", None, filter_condition, col_to_order, default_order, prefix, "", quote_char, aliasing)
    return src_columns if src_columns else ""

def get_src_pkey_columns_as_list(df_column_map: DataFrame, prefix: str, default_order: str = "asc", quote_char: str = '"', aliasing: str = "No"):
    """
    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.
        prefix (str): column prefix, if any
        default_order: sort order
        quote_char: character used to quote column names
        aliasing: alias column names (Yes/No)
    Returns:
        str: a comma separated list of column names
    """
    filter_condition = func.col("src_pk_column_name").isNotNull() & func.col("tgt_column_name").isNotNull()
    col_to_order = "src_pk_column_position"
    src_pk_columns = build_column_clause(df_column_map, "src_pk_column_name", None, filter_condition, col_to_order, default_order, prefix, "", quote_char, aliasing)
    return src_pk_columns if src_pk_columns else ""

def get_src_nonkey_columns_as_list(df_column_map: DataFrame, prefix: str, default_order: str = "asc", quote_char: str = '"', aliasing: str = "No"):
    """
    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.
        prefix (str): column prefix, if any
        default_order: sort order
        quote_char: character used to quote column names
        aliasing: alias column names (Yes/No)
    Returns:
        str: a comma separated list of column names
    """
    filter_condition = func.col("src_column_name").isNotNull() & func.col("tgt_column_name").isNotNull() & func.col("src_pk_column_name").isNull() & func.col("src_column_expression").isNull()
    col_to_order = "src_column_position"
    src_nonkey_columns = build_column_clause(df_column_map, "src_column_name", None, filter_condition, col_to_order, default_order, prefix, "", quote_char, aliasing)
    return src_nonkey_columns if src_nonkey_columns else ""

def get_src_additional_columns_as_list(df_column_map: DataFrame, prefix: str = "", default_order: str = "asc", quote_char: str = '"', aliasing: str = "No"):
    """
    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.
        prefix (str): column prefix, if any
        default_order: sort order
        quote_char: character used to quote column names
        aliasing: alias column names (Yes/No)
    Returns:
        str: a comma separated list of column names
    """
    filter_condition = func.col("src_column_name").isNotNull() & func.col("tgt_column_name").isNotNull() & func.col("src_column_expression").isNotNull()
    col_to_order = "src_column_position"
    computed_columns = build_column_clause(df_column_map, "src_column_expression", None, filter_condition, col_to_order, default_order, prefix, "", quote_char, aliasing)
    return computed_columns if computed_columns else ""

def get_tgt_columns_as_list(df_column_map: DataFrame, prefix: str, default_order: str = "asc", quote_char: str = "`", aliasing: str = "No"):
    """
    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.
        prefix (str): column prefix, if any
        default_order: sort order
        quote_char: character used to quote column names
        aliasing: alias column names (Yes/No)
    Returns:
        str: a comma separated list of column names
    """
    filter_condition = func.col("src_column_name").isNotNull() & func.col("tgt_column_name").isNotNull() & func.col("src_column_expression").isNull() & func.col("dml_action").isNull()
    col_to_order = "tgt_column_position"
    tgt_columns = build_column_clause(df_column_map, None, "tgt_column_name", filter_condition, col_to_order, default_order, "", prefix, quote_char, aliasing)
    return tgt_columns if tgt_columns else ""

def get_tgt_pkey_columns_as_list(df_column_map: DataFrame, prefix: str, default_order: str = "asc", quote_char: str = '`', aliasing: str = "No"):
    """
    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.
        prefix (str): column prefix, if any
        default_order: sort order
        quote_char: character used to quote column names
        aliasing: alias column names (Yes/No)
    Returns:
        str: a comma separated list of column names
    """
    filter_condition = func.col("src_column_name").isNotNull() & func.col("tgt_pk_column_name").isNotNull()
    col_to_order = "tgt_pk_column_position"
    tgt_pk_columns = build_column_clause(df_column_map, None, "tgt_pk_column_name", filter_condition, col_to_order, default_order, "", prefix, quote_char, aliasing)
    return tgt_pk_columns if tgt_pk_columns else ""

def get_tgt_nonkey_columns_as_list(df_column_map: DataFrame, prefix: str, default_order: str = "asc", quote_char: str = '`', aliasing: str = "No"):
    """
    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.
        prefix (str): column prefix, if any
        default_order: sort order
        quote_char: character used to quote column names
        aliasing: alias column names (Yes/No)
    Returns:
        str: a comma separated list of column names
    """
    filter_condition = func.col("src_column_name").isNotNull() & func.col("tgt_column_name").isNotNull() & func.col("tgt_pk_column_name").isNull() & func.col("src_column_expression").isNull() & func.col("dml_action").isNull()
    order_by = "tgt_column_position"
    src_nonkey_columns = build_column_clause(df_column_map, None, "tgt_column_name", filter_condition, order_by, default_order, prefix, "", quote_char, aliasing)
    return src_nonkey_columns if src_nonkey_columns else ""

def get_tgt_additional_columns_as_list(df_column_map: DataFrame, default_order: str = "asc", prefix: str = "", quote_char: str = '`', aliasing: str = "No"):
    """
    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.
        prefix (str): column prefix, if any
        default_order: sort order
        quote_char: character used to quote column names
        aliasing: alias column names (Yes/No)
    Returns:
        str: a comma separated list of column names
    """
    filter_condition = func.col("src_column_name").isNotNull() & func.col("tgt_column_name").isNotNull() & func.col("src_column_expression").isNotNull()
    col_to_order = "tgt_column_position"
    computed_columns = build_column_clause(df_column_map, None, "tgt_column_name", filter_condition, col_to_order, default_order, "", prefix, quote_char, aliasing)
    return computed_columns if computed_columns else ""

def get_audit_columns_as_list(df_column_map: DataFrame, prefix: str, default_order: str = "asc", dml_op: str = "insert,update", quote_char: str = '`', aliasing: str = "No"):
    """
    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.
        prefix (str): column prefix, if any
        default_order: sort order
        dml_op (str): dml operator
        quote_char (str): character used to quote column names
        aliasing (str): alias column names (Yes/No)
    Returns:
        str: a comma separated list of column names
    """
    dml_op = dml_op.lower()
    if not any(op in dml_op for op in ["insert", "update"]):
       return ""
    dml_ops = [op.strip() for op in dml_op.split(",") if op.strip()]
    dml_op = "|".join([fr"\b{op}\b" for op in dml_ops])
    filter_by = func.col("src_column_name").isNull() & func.col("tgt_column_name").isNotNull() & (func.col("dml_action").rlike(rf"\b{dml_op}\b")) # audit columns
    col_to_order = "tgt_column_position"
    audit_cols = build_column_clause(df_column_map, None, "tgt_column_name", filter_by, col_to_order, default_order, quote_char, prefix, quote_char, aliasing)
    return audit_cols if audit_cols else ""

def get_cluster_columns_as_list(df_column_map: DataFrame, prefix: str, default_order: str = "asc", quote_char: str = '`', aliasing: str = "No"):
    """
    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.
        prefix (str): column prefix, if any
        default_order: sort order
        quote_char: character used to quote column names
        aliasing: alias column names (Yes/No)
    Returns:
        str: a comma separated list of column names
    """
    filter_by = func.col("tgt_cluster_column_name").isNotNull()
    col_to_order = "tgt_cluster_column_position"
    cluster_cols = build_column_clause(df_column_map, "", "tgt_cluster_column_name", filter_by, col_to_order, default_order, "", prefix, quote_char, aliasing)
    return cluster_cols if cluster_cols else ""

def get_all_columns_as_join(df_column_map: DataFrame, tgt_prefix: str, src_prefix: str, default_order: str = "asc", quote_char: str = '`', aliasing: str = "No"):
    """
    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.
        tgt_prefix (str): column prefix for target columns
        src_prefix (str): column prefix for source columns
        default_order: sort order
        quote_char: character used to quote column names
        aliasing: alias column names (Yes/No)
    Returns:
        str: a sql join style string
    """
    filter_by = func.col("src_column_name").isNotNull() & func.col("tgt_column_name").isNotNull() & func.col("dml_action").isNull() & func.col("src_column_expression").isNull()
    col_to_order = "tgt_column_position"
    all_cols = build_column_clause(df_column_map, "tgt_column_name", "src_column_name", filter_by, col_to_order, default_order, tgt_prefix, src_prefix, quote_char, aliasing)
    return all_cols if all_cols else ""

def get_pkey_columns_as_join(df_column_map: DataFrame, tgt_prefix: str, src_prefix: str, default_order: str = "asc", quote_char: str = '`', aliasing: str = "No"):
    """
    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.
        tgt_prefix (str): column prefix for target columns
        src_prefix (str): column prefix for source columns
        default_order: sort order
        quote_char: character used to quote column names
        aliasing: alias column names (Yes/No)
    Returns:
        str: a sql join style string
    """
    filter_by = func.col("src_column_name").isNotNull() & func.col("tgt_pk_column_name").isNotNull()            # join pkey columns
    col_to_order = "tgt_pk_column_position"
    pkey_cols = build_column_clause(df_column_map, "tgt_column_name", "src_column_name", filter_by, col_to_order, default_order, tgt_prefix, src_prefix, quote_char, aliasing)
    return pkey_cols if pkey_cols else ""

def get_nonkey_columns_as_join(df_column_map: DataFrame, tgt_prefix: str, src_prefix: str, default_order: str = "asc", quote_char: str = '`', aliasing: str = "No"):
    """
    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.
        tgt_prefix (str): column prefix for target columns
        src_prefix (str): column prefix for source columns
        default_order: sort order
        quote_char: character used to quote column names
        aliasing: alias column names (Yes/No)
    Returns:
        str: a sql join style string
    """
    filter_by = func.col("src_column_name").isNotNull() & func.col("tgt_pk_column_name").isNull() & func.col("src_column_expression").isNull() & func.col("dml_action").isNull()         # join nonkey columns
    col_to_order = "tgt_column_position"
    nonkey_cols = build_column_clause(df_column_map, "tgt_column_name", "src_column_name", filter_by, col_to_order, default_order, tgt_prefix, src_prefix, quote_char, aliasing)
    return nonkey_cols if nonkey_cols else ""

def get_additional_columns_as_join(df_column_map: DataFrame, tgt_prefix: str, src_prefix: str, default_order: str = "asc", quote_char: str = '`', aliasing: str = "No"):
    """
    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.
        tgt_prefix (str): column prefix for target columns
        src_prefix (str): column prefix for source columns
        default_order: sort order
        quote_char: character used to quote column names
        aliasing: alias column names (Yes/No)
    Returns:
        str: a sql join style string
    """
    filter_by = func.col("src_column_name").isNotNull() & func.col("tgt_column_name").isNotNull() & func.col("src_column_expression").isNotNull()
    col_to_order = "tgt_column_position"
    additional_cols = build_column_clause(df_column_map, "tgt_column_name", "src_column_name", filter_by, col_to_order, default_order, tgt_prefix, src_prefix, quote_char, aliasing)
    return additional_cols if additional_cols else ""

def get_audit_columns_as_join(df_column_map: DataFrame, tgt_prefix: str, src_prefix: str, default_order: str = "asc", dml_op: str = "insert,update", quote_char: str = '`', aliasing: str = "No"):
    """
    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.
        tgt_prefix (str): column prefix for target columns
        src_prefix (str): column prefix for source columns
        default_order (str): sort order
        dml_op (str): dml operation
        quote_char (str): character used to quote column names
        aliasing (str): alias column names (Yes/No)
    Returns:
        str: a sql join style string
    """
    if not any(op in dml_op.lower() for op in ["insert", "update"]):
       return ""
    dml_ops = [op.strip() for op in dml_op.split(",") if op.strip()]
    dml_op = "|".join([fr"\b{op}\b" for op in dml_ops])
    filter_by = func.col("src_column_name").isNull() & func.col("tgt_column_name").isNotNull() & (func.col("dml_action").rlike(rf"\b{dml_op}\b")) # audit columns
    col_to_order = "tgt_column_position"
    additional_cols = build_column_clause(df_column_map, "tgt_column_name", "tgt_column_name", filter_by, col_to_order, default_order, tgt_prefix, src_prefix, quote_char, aliasing)
    return additional_cols if additional_cols else ""

def bld_upd_expr_for_audit_columns(df_column_map: DataFrame) -> str:
    """
    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.
    Returns:
        str: an update style expression
    """
    df_filtered = df_column_map.filter( (func.col("dml_action").isNotNull()) & (func.lower(func.col("dml_action")).contains("update")) )
    return ", ".join([f"{row['tgt_column_name']} = current_timestamp()" for row in df_filtered.select('tgt_column_name').collect() if row['tgt_column_name']])

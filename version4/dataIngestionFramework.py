import inspect
import logging, re, json, sys, uuid
from logging import Logger, Handler
import pandas as pd
from typing import Optional, List, Tuple, Union
from databricks.sdk.runtime import dbutils
from delta.tables import DeltaTable
from datetime import datetime, timedelta, timezone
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
            "dedup_rows_deleted": 0,
            "dedup_tied_keys": 0,           # keys whose newest copies share the same timestamp; kept, not deleted
            "cluster_keys_changed": False,  # set by sync_liquid_cluster; housekeeping runs OPTIMIZE FULL only then (fix plan 4.1)
            "warnings": [],                 # problems that do not fail the table, e.g. clustering not applied (fix plan 3.5)
            # version 4: values for the run log table that were only in log lines, or not recorded (plan L1, L4)
            "sync_status": None,            # "completed" or "failed", set by sync_sap_data_to_raw
            "failed_step": None,            # step name alone, e.g. "truncate target table"
            "table_created": False,         # the target table was created in this sync
            "table_start_utc": None,
            "table_end_utc": None,
            "table_time_in_minutes": None,
            "batch_size": None,
            "batches": 0,                   # LIMIT/OFFSET pages read
            "dedup_time_in_minutes": None,
            "clustering_after": None,       # "AUTO" or the key list after housekeeping
            "optimize_time_in_minutes": None,
            "vacuum_time_in_minutes": None,
            "post_sync_sql_time_in_minutes": None,
            "post_sync_sql_operation": None,
            "post_sync_sql_rows": None,
            "dedup_scope": None,            # 'table' or 'incremental', set by set_dedup_scope (plan L15)
            "dedup_since_utc": None,        # incremental cutoff; None for the whole table
        }
        return sync_rec
    except AttributeError as err_text:
        # Handle missing attributes in df_tbl2sync
        function_name = inspect.currentframe().f_code.co_name
        print(f"Function: {function_name}: Error: {err_text}")
        return {}


def log_message(lg: Optional[logging.Logger], level: str, message: str, stacklevel: int = 2) -> None:
    """
    Write a message to the logger, or print it when no logger is available.
    stacklevel=2 records the caller's function and line, not log_message's (plan L11).
    Args:
        lg (logging.Logger): logging handle, may be None
        level (str): logging level name, e.g. "info", "warning", "error"
        message (str): message text
        stacklevel (int): frames to skip for the function and line in the log record
    """
    if lg:
        getattr(lg, level)(message, stacklevel=stacklevel)
    else:
        print(message)


def add_sync_warning(sync_rec: Optional[dict], lg: Optional[logging.Logger], message: str) -> None:
    """
    Log a warning and keep it in sync_rec["warnings"], so the run log record shows it.
    For problems that do not fail the table (fix plan 3.5).
    Args:
        sync_rec (dict): sync record, may be None
        lg (logging.Logger): logging handle, may be None
        message (str): warning text
    """
    log_message(lg, "warning", message, stacklevel=3)
    if sync_rec is not None:
        sync_rec.setdefault("warnings", []).append(message)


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


def escape_sql_string(text) -> str:
    """
    Escape text for a Spark SQL string literal in single or double quotes: backslash first, then both quote
    characters (fix plan 5.15). Used for table and column comments.
    Args:
        text: value to escape; None is treated as ""
    Returns:
        str: escaped text, without the surrounding quotes
    """
    return str(text if text is not None else "").replace("\\", "\\\\").replace("'", "\\'").replace('"', '\\"')


def exec_query(dif_spark: SparkSession, jdbc_option: dict, query_str: str, lg: logging.Logger = None,
               raise_on_error: bool = False, args: Optional[dict] = None) -> Optional[DataFrame]:
    """
    Run a query with spark.sql (jdbc_option empty) or over JDBC (jdbc_option set).
    Args:
        dif_spark (SparkSession): Active Spark session
        jdbc_option (dict): JDBC options; empty or None runs the query in Databricks
        query_str (str): query to run
        lg (logging.Logger): logging handle
        raise_on_error (bool): when True, log the error and re-raise it; when False, log it and return None
        args (dict): values for named parameter markers (:name) in query_str; spark.sql only (fix plan 5.10)
    Returns:
        Optional[DataFrame]: result DataFrame, or None on error when raise_on_error is False
    """
    try:
        if jdbc_option:
            df = dif_spark.read.format("jdbc").options(**jdbc_option).option("query", query_str).load()
        elif args:
            df = dif_spark.sql(query_str, args=args)
        else:
            df = dif_spark.sql(query_str)
        return df

    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        log_message(lg, "error", f"Function: {function_name} Query: {query_str} Error: {err_text}")
        if raise_on_error:
            raise
        return None


# Allowed run parameter (widget) values (fix plan 5.10). catalog_name and source_type become part of table names,
# so they are limited to plain identifiers. source_system is also used in the secret scope name.
# Category and frequency are LIKE patterns, so % and _ are allowed; spaces and hyphens are allowed in labels.
RUN_PARAMETER_PATTERNS = {
    "catalog_name": (r"[A-Za-z0-9_]+\.[A-Za-z0-9_]+", "catalog.schema, letters, digits and _ only"),
    "source_type": (r"[A-Za-z0-9_]+", "letters, digits and _ only"),
    "source_system": (r"[A-Za-z0-9_-]+", "letters, digits, _ and - only"),
    "data_sync_category": (r"[A-Za-z0-9_% -]+", "letters, digits, spaces, _, -, and the LIKE wildcards % and _ only"),
    "data_sync_frequency": (r"[A-Za-z0-9_% -]+", "letters, digits, spaces, _, -, and the LIKE wildcards % and _ only"),
}


def validate_run_parameters(catalog_name, source_type, source_system, data_sync_category, data_sync_frequency) -> str:
    """
    Check the run parameters (notebook widgets) before they are used in SQL, secret scope or file names
    (fix plan 5.10).
    Args:
        catalog_name (str): config catalog and schema, e.g. bi_test.db_jobctl
        source_type (str): e.g. saphana
        source_system (str): e.g. s4p
        data_sync_category (str): LIKE pattern, e.g. MISC or %
        data_sync_frequency (str): LIKE pattern, e.g. IntraDaily or %
    Returns:
        str: "" when all values are valid, otherwise a message naming each invalid parameter
    """
    values = {"catalog_name": catalog_name, "source_type": source_type, "source_system": source_system,
              "data_sync_category": data_sync_category, "data_sync_frequency": data_sync_frequency}
    problems = []
    for name, value in values.items():
        pattern, rule = RUN_PARAMETER_PATTERNS[name]
        if not isinstance(value, str) or not value.strip():
            problems.append(f"{name} is missing or empty")
        elif not re.fullmatch(pattern, value):
            problems.append(f"{name} '{value}' is not valid ({rule})")
    return "; ".join(problems)


def source_system_init(dif_spark: SparkSession, dif_config_catalog_schema: str, source_type: str, source_system: str,
                       data_sync_category: str, data_sync_frequency: str) -> list[Row]:
    """
    Retrieve configuration details for a source system from the metadata catalog.
    The parameters are validated first (fix plan 5.10). catalog and source_type form the table names; the
    other values are bound as named parameters, not formatted into the SQL text.
    Args:
        dif_spark (SparkSession): Active Spark session
        dif_config_catalog_schema (str): Data ingestion framework's config catalog and schema. e.g., dev_data_ingestion_framework.config
        source_type (str): Type of the source system (e.g., "RDBMS", "API")
        source_system (str): Specific source system name
        data_sync_category (str): Sync category filter
        data_sync_frequency (str): Sync frequency filter
    Returns:
        List[Row]: config rows, or an empty list when a parameter is invalid or the query fails
    """
    function_name = inspect.currentframe().f_code.co_name
    parameter_error = validate_run_parameters(dif_config_catalog_schema, source_type, source_system,
                                              data_sync_category, data_sync_frequency)
    if parameter_error:
        print(f"Function: {function_name}: Invalid run parameter(s): {parameter_error}")
        return []
    query_str = f"""select s.source_type, s.target_catalog, s.target_schema, s.audit_columns, s.source_table_metadata_query, s.source_table_comment_query, s.source_table_column_comment_query, s.target_table_metadata_query, s.target_table_exists_query, s.target_table_pkey_exists_query, s.dif_timestamps_catalog_schema, s.dif_logs_table_name, t.* from {dif_config_catalog_schema}.{source_type}_source_table as t inner join {dif_config_catalog_schema}.source_system as s on t.source_system = s.source_system where s.source_type = :source_type and s.source_system = :source_system and  ifnull(t.data_sync_category, '%') like :data_sync_category and ifnull(t.data_sync_frequency, '%') like :data_sync_frequency and t.suspend_sync = false order by t.sync_order, t.target_table"""
    args = {"source_type": source_type, "source_system": source_system,
            "data_sync_category": data_sync_category, "data_sync_frequency": data_sync_frequency}
    try:
        df = exec_query(dif_spark, {}, query_str, None, args=args)
        return df.collect() if df else []
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        print(f"Function: {function_name} Query: {query_str} Error: {err_text}")
        return []


# source_system.dif_logs_table_name: a three-part name catalog.schema.table of plain identifiers (plan L2).
# It is used in INSERT and DELETE statements, so nothing else is allowed.
LOG_TABLE_NAME_PATTERN = r"[A-Za-z0-9_]+\.[A-Za-z0-9_]+\.[A-Za-z0-9_]+"


def validate_log_table_name(name: Optional[str]) -> str:
    """
    Check source_system.dif_logs_table_name (plan L2).
    Args:
        name (str): config value, e.g. bi_test.db_jobctl.dif_sync_log
    Returns:
        str: "" when valid, otherwise the problem
    """
    if not isinstance(name, str) or not re.fullmatch(LOG_TABLE_NAME_PATTERN, name.strip()):
        return (f"dif_logs_table_name '{name}' is not valid: use catalog.schema.table, "
                f"letters, digits and _ only")
    return ""


def get_dif_logs_table_name(dif_spark: SparkSession, dif_config_catalog_schema: str, source_type: str,
                            source_system: str, lg: Optional[logging.Logger] = None) -> Optional[str]:
    """
    The run log table for a source system, read from source_system.dif_logs_table_name (plan L2, L8).
    Read on its own, before the table config, so a run that finds no tables still gets a run record.
    The run parameters must already be validated (validate_run_parameters).
    Args:
        dif_spark (SparkSession): Active Spark session
        dif_config_catalog_schema (str): config catalog and schema, e.g. bi_test.db_jobctl
        source_type (str): e.g. saphana
        source_system (str): e.g. s4p
        lg (logging.Logger): logging handle
    Returns:
        Optional[str]: the table name, or None when it is NULL, invalid or cannot be read (a warning is logged)
    """
    query_str = (f"select dif_logs_table_name from {dif_config_catalog_schema}.source_system "
                 f"where source_type = :source_type and source_system = :source_system")
    df = exec_query(dif_spark, {}, query_str, lg, args={"source_type": source_type, "source_system": source_system})
    row = df.first() if df is not None else None
    name = row[0] if row is not None else None
    if not has_value(name):
        log_message(lg, "warning", f"No dif_logs_table_name for SourceType {source_type}, SourceSystem {source_system} "
                                   f"in {dif_config_catalog_schema}.source_system: this run is not logged to a table.")
        return None
    problem = validate_log_table_name(name)
    if problem:
        log_message(lg, "warning", f"{problem}. This run is not logged to a table.")
        return None
    return name.strip()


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
    JDBC connection options for the source system, read from the secret scope (Snowflake support removed,
    fix plan 5.18).
    Args:
        scope_name (str): Name of the secret scope, e.g. saphana-s4p
    Returns:
        dict: JDBC options user, password, url and driver
    Raises:
        Exception: from dbutils.secrets.get when the scope or a key does not exist
    """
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
            "`" + src_col.src_column_name + "`" + "    " + src_col.tgt_data_type + "    " + src_col.tgt_null_status + "    COMMENT '" +
            escape_sql_string(src_col.src_column_comment) + "'" for src_col in src_columns)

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
            tbl_comment_cleaned = escape_sql_string(tbl_comment)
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
                    comment_text = escape_sql_string(tgt_column_comment)
                    comment_clause = f' COMMENT "{comment_text}"'
                # Each step raises on error, so a failed ADD COLUMN, nullability or default returns False and the
                # new table is dropped by check_and_create_target_table (fix plan 5.19)
                query_str = f"""ALTER TABLE {target_table_name} ADD COLUMN {tgt_column} {tgt_column_type}{comment_clause};"""
                exec_query(dif_spark, {}, query_str, lg, raise_on_error=True)

                # Set nullability if specified
                if tgt_column_nullability:
                    query_str = f"""ALTER TABLE {target_table_name} ALTER COLUMN {tgt_column} SET {tgt_column_nullability};"""
                    exec_query(dif_spark, {}, query_str, lg, raise_on_error=True)

                # Set default value if specified
                if tgt_column_default:
                    query_str = f"""ALTER TABLE {target_table_name} ALTER COLUMN {tgt_column} SET DEFAULT {tgt_column_default};"""
                    exec_query(dif_spark, {}, query_str, lg, raise_on_error=True)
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
    """
    Create the target table when it does not exist, then add the primary key when it is missing.
    The creation steps run only for a new table. When post_creation_sql, the computed columns or the audit columns
    fail, the new (empty) table is dropped and 'No' is returned, so the table fails and the next run creates it again
    from scratch (fix plan 5.19). Table comments, column tags and table properties stay log-and-continue (D2).
    Returns:
        str: 'Yes' when the table exists or was created completely, otherwise 'No'
    """
    is_table_created = 'No'
    query_str = ""
    target_table_name = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
    created_here = False        # the table was created in this call
    setup_complete = False

    def drop_new_table(reason: str) -> str:
        # The table was created in this call and holds no rows yet: drop it so the next run retries the creation
        sync_rec["error"] = f"check_and_create_target_table: {reason}; new table {target_table_name} dropped"
        log_message(lg, "error", f"Table setup failed for new table {target_table_name}: {reason}. "
                                 f"Dropping the new, empty table so the next run creates it again.")
        if exec_query(dif_spark, {}, f"DROP TABLE IF EXISTS {target_table_name}", lg) is None:
            log_message(lg, "error", f"Could not drop the new table {target_table_name}; drop it before the next run.")
        return 'No'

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
            created_here = True

            # Add comments to target table
            add_target_table_comments(dif_spark, jdbc_options, df_tbl2sync, lg)
            # Add column tags to target table
            add_target_table_column_tags(dif_spark, jdbc_options, df_tbl2sync, lg)

            # Apply post-creation SQL if available. It is Databricks SQL, so it runs with spark.sql
            # (empty JDBC options), not on the source system (fix plan 3.1).
            if (df_tbl2sync.post_creation_sql or "").strip():
                query_str = df_tbl2sync.post_creation_sql
                if exec_query(dif_spark, {}, query_str, lg) is None:
                    return drop_new_table("post_creation_sql failed")
                log_message(lg, "info", f"post_creation_sql applied to {target_table_name}: {query_str}")

            # Add computed columns, if any - add these first before adding audit columns
            if not add_additional_columns(dif_spark, df_tbl2sync, column_type='computed columns', lg=lg):
                return drop_new_table("adding the computed columns failed")

            # Add audit columns
            if not add_additional_columns(dif_spark, df_tbl2sync, column_type='audit columns', lg=lg):
                return drop_new_table("adding the audit columns failed")
            setup_complete = True
            sync_rec["table_created"] = True    # for the run log table (version 4)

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
        if created_here and not setup_complete:
            return drop_new_table(f"unexpected error during table setup: {err_text}")
        return is_table_created


def load_target_table_columns(dif_spark: SparkSession, df_tbl: Row, lg: logging.Logger = None) -> Optional[DataFrame]:
    """
    Load target table columns, including primary key details. Clustering is read separately by
    get_table_clustering (DESCRIBE DETAIL) in sync_liquid_cluster; the column map carries no cluster columns.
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

        # Return ordered DataFrame by column position
        df_tgt_tbl_cols = df_tgt.orderBy(func.col("tgt_column_position")).cache()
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
    required_cols = {"src_column_name", "src_column_position", "src_data_type", "src_null_status", "src_pk_column_name", "src_pk_column_position", "tgt_data_type", "tgt_null_status", "src_column_comment", "tgt_column_name", "tgt_column_position", "tgt_pk_column_name", "tgt_pk_column_position", "dml_action", "src_column_expression"}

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


# Liquid clustering limits (https://docs.databricks.com/aws/en/tables/clustering, read 2026-12-21):
# at most four keys; keys must be date, timestamp, timestamp_ntz, string, integer types, float, double or decimal.
# char and varchar are stored as string. Names are Spark DataType.typeName() values.
MAX_CLUSTER_KEYS = 4
CLUSTER_KEY_TYPES = {"date", "timestamp", "timestamp_ntz", "string", "char", "varchar",
                     "integer", "long", "short", "byte", "float", "double", "decimal"}


def get_table_column_types(dif_spark: SparkSession, table_name: str, lg: Optional[logging.Logger] = None) -> Optional[dict]:
    """
    Read the columns of a table and their Spark type names from the table schema (metadata only, no data read).
    Args:
        dif_spark (SparkSession): Active Spark session
        table_name (str): fully qualified table name
        lg (logging.Logger): logging handle
    Returns:
        Optional[dict]: {column name: type name, e.g. "string", "decimal", "binary"}, or None if it could not be read
    """
    try:
        return {field.name: field.dataType.typeName() for field in dif_spark.table(table_name).schema.fields}
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        log_message(lg, "error", f"Function: {function_name} Could not read the columns of {table_name}: {err_text}")
        return None


def validate_cluster_columns(liquid_cluster_expression: Optional[str], column_types: dict) -> List[str]:
    """
    Check a column-list liquid_cluster_expression against the target table's columns (fix plan 3.5).
    Rules: no empty entries, no column listed twice, at most MAX_CLUSTER_KEYS keys, every key a column of the
    table (names compared case-insensitively, backticks removed), and every key of a type in CLUSTER_KEY_TYPES.
    Args:
        liquid_cluster_expression (str): config value, e.g. "MANDT, `/PRA/DOC_NO`"
        column_types (dict): {column name: type name} of the target table, from get_table_column_types
    Returns:
        List[str]: the problems found; empty when the expression is valid
    """
    entries = [e.strip().strip("`").strip() for e in (liquid_cluster_expression or "").split(",")]
    problems = []
    if any(not e for e in entries):
        problems.append("the list has an empty entry")
    keys = [e for e in entries if e]

    unique_keys, repeated = {}, []          # lower-case name -> name as configured, first occurrence kept
    for key in keys:
        if key.lower() in unique_keys:
            if unique_keys[key.lower()] not in repeated:
                repeated.append(unique_keys[key.lower()])
        else:
            unique_keys[key.lower()] = key
    if repeated:
        problems.append(f"listed more than once: {', '.join(repeated)}")

    if len(unique_keys) > MAX_CLUSTER_KEYS:
        problems.append(f"{len(unique_keys)} keys; Databricks allows at most {MAX_CLUSTER_KEYS}")

    columns = {name.lower(): (name, str(type_name).lower()) for name, type_name in column_types.items()}
    missing = [k for low, k in unique_keys.items() if low not in columns]
    if missing:
        problems.append(f"not a column of the table: {', '.join(missing)}")

    unsupported = [f"{columns[low][0]} ({columns[low][1]})" for low in unique_keys
                   if low in columns and columns[low][1] not in CLUSTER_KEY_TYPES]
    if unsupported:
        problems.append(f"type not supported for a clustering key: {', '.join(unsupported)}")
    return problems


def sync_liquid_cluster(dif_spark: SparkSession, df_tbl2sync: Row, df_column_map: Optional[DataFrame] = None, lg: Optional[logging.Logger] = None,
                        sync_rec: Optional[dict] = None) -> bool:
    """
    Make the table's liquid clustering match liquid_cluster_expression. Changes the table only when
    the current clustering differs from the config.

    Rules:
      1. NULL, empty or '_AUTO_' (any case): ALTER TABLE ... CLUSTER BY AUTO, unless automatic clustering
         is already on (fix plan D6: tables without an expression use automatic clustering).
      2. A column list: ALTER TABLE ... CLUSTER BY (`col1`, `col2`, ...), unless the table is already
         clustered by those columns in that order (names compared case-insensitively). Before the ALTER,
         the list is checked against the table's columns (validate_cluster_columns, fix plan 3.5); an invalid
         list is not applied. When this ALTER succeeds, sync_rec["cluster_keys_changed"] is set to True,
         so housekeeping runs OPTIMIZE FULL in this sync only (fix plan 4.1).
    A clustering problem does not fail the table (D2). It is logged as a warning and added to
    sync_rec["warnings"], so the Sync Summary and the parsed run summary show it (fix plan 3.5).
    Args:
        dif_spark (SparkSession): Active Spark session
        df_tbl2sync (Row): Row containing table synchronization metadata
        df_column_map (DataFrame): not used; kept for call compatibility
        lg (logging.Logger): logging handle
        sync_rec (dict): optional; receives "cluster_keys_changed" and "warnings"
    Returns:
        bool: True if the clustering matches the config (changed or not), False on error.
    """
    table_name = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
    function_name = inspect.currentframe().f_code.co_name
    query_str = ""
    not_changed = f"Liquid clustering for {table_name} not changed"
    try:
        expression = df_tbl2sync.liquid_cluster_expression
        mode, columns = parse_liquid_cluster_expression(expression)
        if mode == "none":
            mode = "auto"               # D6: no expression means automatic clustering

        current = get_table_clustering(dif_spark, table_name, lg)
        if current is None:
            add_sync_warning(sync_rec, lg, f"{not_changed}: could not read its current clustering.")
            return False
        current_auto, current_columns = current

        if mode == "auto":
            if current_auto:
                return True
            query_str = f"ALTER TABLE {table_name} CLUSTER BY AUTO"
        else:
            if not current_auto and [c.lower() for c in current_columns] == [c.lower() for c in columns]:
                return True
            column_types = get_table_column_types(dif_spark, table_name, lg)
            if column_types is None:
                add_sync_warning(sync_rec, lg, f"{not_changed}: could not read its columns to check "
                                               f"liquid_cluster_expression '{expression}'.")
                return False
            problems = validate_cluster_columns(expression, column_types)
            if problems:
                add_sync_warning(sync_rec, lg, f"{not_changed}: liquid_cluster_expression '{expression}' is not valid: "
                                               f"{'; '.join(problems)}. Fix the config row.")
                return False
            query_str = f"ALTER TABLE {table_name} CLUSTER BY (" + ", ".join(f"`{c}`" for c in columns) + ")"

        if exec_query(dif_spark, {}, query_str, lg) is None:
            add_sync_warning(sync_rec, lg, f"{not_changed}: {query_str} failed (error logged above).")
            return False
        log_message(lg, "info", f"Liquid clustering for {table_name} changed: {query_str}")
        if mode == "columns" and sync_rec is not None:
            sync_rec["cluster_keys_changed"] = True
        return True

    except Exception as err_text:
        log_message(lg, "error", f"Function: {function_name} Query: {query_str} Error: {err_text}")
        add_sync_warning(sync_rec, lg, f"{not_changed}: unexpected error in {function_name}: {err_text}")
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


def run_post_sync_sql(dif_spark: SparkSession, df_tbl2sync: Row, lg: logging.Logger = None,
                      sync_rec: Optional[dict] = None) -> bool:
    """
    Run SQL query (optional) after table synchronization completes
    Args:
        dif_spark (SparkSession): Active Spark session
        df_tbl2sync (Row): Row containing table synchronization metadata
        lg (logging.Logger): Logger for logging errors and information
        sync_rec (dict): optional; receives post_sync_sql_time_in_minutes, post_sync_sql_operation and
                         post_sync_sql_rows for the run log table (version 4)
    Returns:
        bool: True if successful, False otherwise.
    """
    sync_rec = sync_rec if sync_rec is not None else {}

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
            sync_rec["post_sync_sql_time_in_minutes"] = round((datetime.now() - start_datetime).total_seconds() / 60, 2)
            log_message(lg, "info", f"Post-sync SQL for {target_table_name} completed: post_sync_sql_time_in_minutes "
                                    f"{sync_rec['post_sync_sql_time_in_minutes']}")
            operation = get_latest_table_operation(dif_spark, target_table_name, POST_SYNC_SQL_OPERATIONS,
                                                   version_before, lg)
            if operation:
                post_sync_sql_metrics = dict(operation["operationMetrics"] or {})
                post_sync_sql_metrics["operation"] = operation["operation"]
                post_sync_sql_metrics["rows"] = operation_row_count(operation["operation"], post_sync_sql_metrics)
                sync_rec["post_sync_sql_operation"] = post_sync_sql_metrics["operation"]
                sync_rec["post_sync_sql_rows"] = post_sync_sql_metrics["rows"]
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


def build_read_order_by(df_column_map: DataFrame, target_table_name: str, lg: logging.Logger = None) -> str:
    """
    ORDER BY clause for the paged (LIMIT/OFFSET) source read, so pages do not overlap or skip rows (fix plan 2.4).
    Uses the source primary key. When the source has none (for example SAPHANADB.ACDOCA, whose key exists only
    in the target, added by post_creation_sql), uses the target primary key, provided every key column is a plain
    source column (not a computed column). Otherwise returns "" and logs a warning: the read then has no ORDER BY.
    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information
        target_table_name (str): fully qualified target table name, for the log messages
        lg (logging.Logger): logging handle
    Returns:
        str: e.g. 'order by src."RCLNT", src."RLDNR"', or "" when no usable key exists
    """
    src_pk = get_src_pkey_columns_as_list(df_column_map, "src", "asc", '"', "No")
    if src_pk:
        return f"order by {src_pk}"

    tgt_pk_rows = df_column_map.filter(func.col("tgt_pk_column_name").isNotNull()) \
        .orderBy(func.col("tgt_pk_column_position")).collect()
    if not tgt_pk_rows:
        log_message(lg, "warning", f"No primary key in the source or in {target_table_name}: the source is read "
                                   f"without ORDER BY, so LIMIT/OFFSET pages can overlap or skip rows.")
        return ""
    not_source = [r["tgt_pk_column_name"] for r in tgt_pk_rows
                  if r["src_column_name"] is None or r["src_column_expression"] is not None]
    if not_source:
        log_message(lg, "warning", f"No primary key in the source, and primary key column(s) {', '.join(not_source)} "
                                   f"of {target_table_name} are not source columns: the source is read without "
                                   f"ORDER BY, so LIMIT/OFFSET pages can overlap or skip rows.")
        return ""
    columns = ", ".join(f'src."{r["src_column_name"]}"' for r in tgt_pk_rows)
    log_message(lg, "info", f"No primary key in the source: the read of {target_table_name} is ordered by its "
                            f"primary key ({', '.join(r['tgt_pk_column_name'] for r in tgt_pk_rows)}).")
    return f"order by {columns}"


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

        order_by_clause = build_read_order_by(df_column_map, target_table_name, lg)

        ## override load_type if specified; only 'wipeNload' is supported (fix plan 5.5)
        if df_tbl2sync.load_type == 'wipeNload':
            sync_rec['load_type'] = 'wipeNload'
        elif has_value(df_tbl2sync.load_type):
            log_message(lg, "warning", f"load_type '{df_tbl2sync.load_type}' for {target_table_name} is not supported "
                                       f"and is ignored; the load type is '{sync_rec['load_type']}'. "
                                       f"Set load_type to 'wipeNload' or leave it empty.")
        batch_size = get_batch_size(df_tbl2sync, lg)
        sync_rec['batch_size'] = batch_size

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

            read_start_time = datetime.now(timezone.utc).isoformat()      # UTC for the run log table (version 4)
            if sync_rec['sync_start_time'] is None:
                sync_rec['sync_start_time'] = read_start_time

            ## read data from source table
            step = f"read source rows at offset {offset_value}"
            df_source = exec_query(dif_spark, jdbc_options, read_query, lg, raise_on_error=True)
            sync_rec['batches'] += 1

            if read_count > 0:
                step = f"write rows at offset {offset_value}"
                df_source.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(target_table_name)

                write_end_time = datetime.now(timezone.utc).isoformat()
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
        sync_rec['failed_step'] = step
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
            # log-and-continue (D2); version 4 also keeps the failure as a warning in the run log record
            if not run_post_sync_sql(dif_spark, df_tbl2sync, lg, sync_rec):
                add_sync_warning(sync_rec, lg, f"post_sync_sql failed for {sync_rec.get('target_object_name')} "
                                               f"(error logged above); the table still completes.")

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
        # Every table, failed ones included, gets a failed step and a Sync Summary line; the record for the run
        # log table is written later, after housekeeping, by sync_sap_data_to_raw (version 4, plan L4)
        if not success:
            if not sync_rec.get("error"):
                sync_rec["error"] = f"Failed at step: {step}"
            if not sync_rec.get("failed_step"):
                sync_rec["failed_step"] = step
        sync_summary = "Sync Summary: " + json.dumps(sync_rec, sort_keys=True, default=str)
        log_message(lg, "info" if success else "error", sync_summary)
        df_src.unpersist() if df_src else None
        df_tgt.unpersist() if df_tgt else None
        df_column_map.unpersist() if df_column_map else None


# ---------------------------------------------------------------- run log table (version 4, plan L1-L11)

LOG_MESSAGES_TYPE = "ARRAY<STRUCT<logged_at_utc: TIMESTAMP, level: STRING, function: STRING, line: INT, message: STRING>>"

# Columns of the run log table, in table order: (name, Spark SQL type, nullable). tbl_dif_sync_log.sql has the
# same columns (checked by a unit test). "run" records fill the run columns, "table" records the table columns.
# Order (plan L16): what was synced, the outcome, the metrics, then details, and log_messages last.
SYNC_LOG_COLUMNS = [
    # record type, source and target table
    ("record_type", "STRING", False),
    ("source_system", "STRING", True),
    ("source_schema", "STRING", True),
    ("source_table", "STRING", True),
    ("target_catalog", "STRING", True),
    ("target_schema", "STRING", True),
    ("target_table", "STRING", True),
    # outcome
    ("sync_status", "STRING", True),
    ("run_status", "STRING", True),
    ("failed_step", "STRING", True),
    ("error", "STRING", True),
    ("warnings", "ARRAY<STRING>", True),
    # records
    ("records_read", "BIGINT", True),
    ("records_inserted", "BIGINT", True),
    ("records_updated", "BIGINT", True),
    ("records_deleted", "BIGINT", True),
    ("dedup_rows_deleted", "BIGINT", True),
    ("src_table_record_count", "BIGINT", True),
    ("tgt_table_record_count", "BIGINT", True),
    # duration, start and end
    ("table_time_in_minutes", "DOUBLE", True),
    ("table_start_utc", "TIMESTAMP", True),
    ("table_end_utc", "TIMESTAMP", True),
    ("run_time_in_minutes", "DOUBLE", True),
    ("run_start_utc", "TIMESTAMP", True),
    ("run_end_utc", "TIMESTAMP", True),
    # run totals
    ("tables_total", "INT", True),
    ("failed_tables", "ARRAY<STRING>", True),
    # run and config identity
    ("logged_at_utc", "TIMESTAMP", False),
    ("run_id", "STRING", False),
    ("source_type", "STRING", True),
    ("run_data_sync_category", "STRING", True),
    ("run_data_sync_frequency", "STRING", True),
    ("table_data_sync_category", "STRING", True),
    ("table_data_sync_frequency", "STRING", True),
    ("sync_order", "INT", True),
    # load details
    ("load_type", "STRING", True),
    ("table_created", "BOOLEAN", True),
    ("filter_expression", "STRING", True),
    ("timestamp_adjustment_minutes", "INT", True),
    ("target_timestamp1", "STRING", True),
    ("target_timestamp2", "STRING", True),
    ("source_timestamp1", "STRING", True),
    ("source_timestamp2", "STRING", True),
    ("batch_size", "BIGINT", True),
    ("batches", "INT", True),
    ("sync_time_in_minutes", "DOUBLE", True),
    # de-dup details
    ("dedup_scope", "STRING", True),
    ("dedup_since_utc", "TIMESTAMP", True),
    ("dedup_tied_keys", "BIGINT", True),
    ("dedup_time_in_minutes", "DOUBLE", True),
    # clustering and housekeeping
    ("liquid_cluster_expression", "STRING", True),
    ("cluster_keys_changed", "BOOLEAN", True),
    ("clustering_after", "STRING", True),
    ("optimize_time_in_minutes", "DOUBLE", True),
    ("vacuum_time_in_minutes", "DOUBLE", True),
    # post-sync SQL
    ("post_sync_sql_time_in_minutes", "DOUBLE", True),
    ("post_sync_sql_operation", "STRING", True),
    ("post_sync_sql_rows", "BIGINT", True),
    # job context
    ("job_id", "BIGINT", True),
    ("job_run_id", "BIGINT", True),
    ("task_run_id", "BIGINT", True),
    ("run_by", "STRING", True),
    # detail
    ("log_messages", LOG_MESSAGES_TYPE, True),
]

# Records older than this are deleted at the end of each run, for the run's own parameters only (plan L10)
LOG_RETENTION_DAYS = 365


def sync_log_schema():
    """
    Spark schema of the run log table, built from SYNC_LOG_COLUMNS.
    Returns:
        StructType: the schema
    """
    from pyspark.sql import types as T
    simple = {"STRING": T.StringType(), "BIGINT": T.LongType(), "INT": T.IntegerType(), "DOUBLE": T.DoubleType(),
              "BOOLEAN": T.BooleanType(), "TIMESTAMP": T.TimestampType()}
    message = T.StructType([T.StructField("logged_at_utc", T.TimestampType()), T.StructField("level", T.StringType()),
                            T.StructField("function", T.StringType()), T.StructField("line", T.IntegerType()),
                            T.StructField("message", T.StringType())])

    def data_type(sql_type):
        if sql_type == "ARRAY<STRING>":
            return T.ArrayType(T.StringType())
        if sql_type == LOG_MESSAGES_TYPE:
            return T.ArrayType(message)
        return simple[sql_type]
    return T.StructType([T.StructField(name, data_type(sql_type), nullable) for name, sql_type, nullable in SYNC_LOG_COLUMNS])


def to_utc_datetime(value) -> Optional[datetime]:
    """
    A timestamp value as a timezone-aware UTC datetime, so Spark stores the right instant whatever the session
    time zone is. Naive datetimes and ISO strings without an offset are taken as UTC.
    Args:
        value: datetime, ISO 8601 string or None
    Returns:
        Optional[datetime]: aware UTC datetime, or None
    """
    if value is None or value == "":
        return None
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if not isinstance(value, datetime):
        raise TypeError(f"not a timestamp: {value!r}")
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def coerce_log_value(value, sql_type: str):
    """
    Convert a record value to the Python type Spark expects for the column (createDataFrame checks types:
    for example a DOUBLE column rejects the int 0).
    Args:
        value: value from sync_rec or the run record
        sql_type (str): column type from SYNC_LOG_COLUMNS
    Returns:
        the converted value, or None
    """
    if value is None:
        return None
    if sql_type == "STRING":
        return str(value)
    if sql_type in ("BIGINT", "INT"):
        return int(value)
    if sql_type == "DOUBLE":
        return float(value)
    if sql_type == "BOOLEAN":
        return bool(value)
    if sql_type == "TIMESTAMP":
        return to_utc_datetime(value)
    if sql_type == "ARRAY<STRING>":
        return [str(v) for v in value]
    if sql_type == LOG_MESSAGES_TYPE:
        return [(to_utc_datetime(m.get("logged_at_utc")), m.get("level"), m.get("function"),
                 int(m["line"]) if m.get("line") is not None else None, m.get("message")) for m in value]
    raise ValueError(f"unknown log column type {sql_type}")


def build_log_row(record: dict) -> tuple:
    """
    One run log table row, in column order, from a record dict (keys are column names; missing keys are NULL).
    Args:
        record (dict): run or table record
    Returns:
        tuple: values in SYNC_LOG_COLUMNS order
    """
    return tuple(coerce_log_value(record.get(name), sql_type) for name, sql_type, _ in SYNC_LOG_COLUMNS)


class LogMessageBuffer(Handler):
    """
    Logging handler that keeps the log lines in memory, for the log_messages column of the run log table
    (plan L8). take() returns the lines collected since the last call and starts a new list.
    """
    def __init__(self):
        super().__init__()
        self.messages = []

    def emit(self, record):
        try:
            self.messages.append({"logged_at_utc": datetime.fromtimestamp(record.created, tz=timezone.utc),
                                  "level": record.levelname, "function": record.funcName, "line": record.lineno,
                                  "message": record.getMessage()})
        except Exception:
            self.handleError(record)

    def take(self) -> list:
        messages, self.messages = self.messages, []
        return messages


def setup_logging(logtype: str, logger_name: str) -> Union[tuple[None, None], tuple[Logger, LogMessageBuffer]]:
    """
    Set up logging for a run: every line goes to the job/notebook output (stdout) and to an in-memory buffer
    for the run log table (plan L8). No log file is written.
    Args:
        logtype (str): Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
        logger_name (str): name of the logger; unique per run
    Returns:
        tuple: Logger instance and its LogMessageBuffer, or (None, None) on error
    """
    try:
        valid_logtypes = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
        if logtype not in valid_logtypes:
            raise ValueError(f"Invalid logtype: {logtype}. Valid options: {valid_logtypes}.")
        logger = logging.getLogger(logger_name)
        for old in list(logger.handlers):           # a re-used name must not keep handlers of an earlier run
            logger.removeHandler(old)
        logger.setLevel(getattr(logging, logtype))
        logger.propagate = False
        stream = logging.StreamHandler(sys.stdout)
        stream.setFormatter(logging.Formatter(
            'Datetime: %(asctime)s | Level: %(levelname)s | Function: %(funcName)s | Line#: %(lineno)d | Message: %(message)s'))
        buffer = LogMessageBuffer()
        logger.addHandler(stream)
        logger.addHandler(buffer)
        return logger, buffer
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        print(f"Function: {function_name} Error: {err_text}")
        return None, None


def close_logging(lg: Optional[Logger]) -> None:
    """
    Remove and close the run's handlers.
    Args:
        lg (logging.Logger): logger from setup_logging, may be None
    """
    if lg is None:
        return
    for handler in list(lg.handlers):
        lg.removeHandler(handler)
        try:
            handler.flush()
            handler.close()
        except Exception:
            pass


def get_run_context(dif_spark: SparkSession) -> dict:
    """
    Job ids and the user running the sync, for the run log table. Each value is None when it cannot be read
    (for example job ids in an interactive notebook run).
    Args:
        dif_spark (SparkSession): Active Spark session
    Returns:
        dict: job_id, job_run_id, task_run_id, run_by
    """
    context = {"job_id": None, "job_run_id": None, "task_run_id": None, "run_by": None}
    try:
        tags = json.loads(dbutils.notebook.entry_point.getDbutils().notebook().getContext().toJson()).get("tags", {})
        for key, tag in (("job_id", "jobId"), ("job_run_id", "multitaskParentRunId"), ("task_run_id", "runId")):
            value = tags.get(tag)
            context[key] = int(value) if value not in (None, "") and str(value).isdigit() else None
    except Exception:
        pass
    try:
        context["run_by"] = dif_spark.sql("select current_user()").first()[0]
    except Exception:
        pass
    return context


def build_table_record(df_tbl2sync: Row, sync_rec: dict, run_info: dict, messages: list) -> dict:
    """
    The run log record of one table (record_type "table").
    Args:
        df_tbl2sync (Row): config row of the table
        sync_rec (dict): the table's sync record
        run_info (dict): run_id, run parameters and get_run_context values
        messages (list): the table's log lines (LogMessageBuffer.take())
    Returns:
        dict: record keyed by column name
    """
    record = {name: sync_rec.get(name) for name, _, _ in SYNC_LOG_COLUMNS if name in sync_rec}
    record.update(run_info)
    record.update({
        "record_type": "table",
        "logged_at_utc": datetime.now(timezone.utc),
        "log_messages": messages,
        "sync_order": getattr(df_tbl2sync, "sync_order", None),
        "table_data_sync_category": getattr(df_tbl2sync, "data_sync_category", None),
        "table_data_sync_frequency": getattr(df_tbl2sync, "data_sync_frequency", None),
        "source_schema": getattr(df_tbl2sync, "source_schema", None),
        "source_table": getattr(df_tbl2sync, "source_table", None),
        "target_catalog": getattr(df_tbl2sync, "target_catalog", None),
        "target_schema": getattr(df_tbl2sync, "target_schema", None),
        "target_table": getattr(df_tbl2sync, "target_table", None),
        "timestamp_adjustment_minutes": getattr(df_tbl2sync, "timestamp_adjustment_minutes", None),
        "liquid_cluster_expression": getattr(df_tbl2sync, "liquid_cluster_expression", None),
    })
    return record


def build_run_record(run_info: dict, run_status: str, run_start: datetime, run_end: datetime, tables_total: int,
                     failed_tables: List[str], error: Optional[str], warnings: List[str], messages: list) -> dict:
    """
    The run log record of a run (record_type "run").
    Args:
        run_info (dict): run_id, run parameters and get_run_context values
        run_status (str): "completed" or "failed"
        run_start (datetime), run_end (datetime): UTC
        tables_total (int): config rows selected for the run
        failed_tables (List[str]): target tables that failed
        error (str): why the run failed or stopped, None when it completed
        warnings (List[str]): run-level warnings
        messages (list): run-level log lines
    Returns:
        dict: record keyed by column name
    """
    record = dict(run_info)
    record.update({
        "record_type": "run", "logged_at_utc": datetime.now(timezone.utc), "run_status": run_status,
        "run_start_utc": run_start, "run_end_utc": run_end,
        "run_time_in_minutes": round((run_end - run_start).total_seconds() / 60, 2),
        "tables_total": tables_total, "failed_tables": list(failed_tables),
        "error": error, "warnings": list(warnings), "log_messages": messages,
    })
    return record


def write_log_records(dif_spark: SparkSession, log_table: Optional[str], records: List[dict],
                      lg: Optional[logging.Logger] = None) -> bool:
    """
    Append records to the run log table in one commit (plan L1). A failure is a warning and does not fail the
    table or the run (plan L7).
    Args:
        dif_spark (SparkSession): Active Spark session
        log_table (str): run log table name, or None when table logging is off
        records (List[dict]): run or table records
        lg (logging.Logger): logging handle
    Returns:
        bool: True when written (or nothing to write), False otherwise
    """
    if not log_table or not records:
        return True
    try:
        df = dif_spark.createDataFrame([build_log_row(r) for r in records], sync_log_schema())
        df.write.format("delta").mode("append").saveAsTable(log_table)
        return True
    except Exception as err_text:
        log_message(lg, "warning", f"Could not write {len(records)} record(s) to the run log table {log_table}: {err_text}")
        return False


def delete_old_log_records(dif_spark: SparkSession, log_table: Optional[str], run_info: dict,
                           lg: Optional[logging.Logger] = None) -> bool:
    """
    Delete run log records older than LOG_RETENTION_DAYS for this run's parameters only: same source_type,
    source_system, data_sync_category and data_sync_frequency (plan L10). A failure is a warning.
    Args:
        dif_spark (SparkSession): Active Spark session
        log_table (str): run log table name, or None when table logging is off
        run_info (dict): holds the run parameters
        lg (logging.Logger): logging handle
    Returns:
        bool: True when done (or table logging is off), False otherwise
    """
    if not log_table:
        return True
    query_str = (f"DELETE FROM {log_table} WHERE source_type = :source_type AND source_system = :source_system "
                 f"AND run_data_sync_category = :run_data_sync_category "
                 f"AND run_data_sync_frequency = :run_data_sync_frequency "
                 f"AND logged_at_utc < current_timestamp() - INTERVAL {LOG_RETENTION_DAYS} DAYS")
    args = {k: run_info.get(k) for k in ("source_type", "source_system", "run_data_sync_category",
                                         "run_data_sync_frequency")}
    try:
        dif_spark.sql(query_str, args=args)
        return True
    except Exception as err_text:
        log_message(lg, "warning", f"Could not delete old records from the run log table {log_table}: {err_text}")
        return False


# ---------------------------------------------------------------- de-dup scope per table (version 4, plan L15)

DEDUP_SCOPES = ("table", "incremental")
# The incremental cutoff is moved back by this margin, so a small difference between the driver clock
# (table_start_utc) and the Spark clock (current_timestamp() in the audit column) cannot skip rows.
DEDUP_INCREMENTAL_MARGIN_MINUTES = 60


def get_dedup_scope(df_tbl2sync: Row, sync_rec: Optional[dict] = None, lg: Optional[logging.Logger] = None) -> str:
    """
    The configured de-dup scope of a table: saphana_source_table.dedup_scope, 'table' or 'incremental'
    (case-insensitive). NULL or blank means 'table'; any other value is a warning and 'table' is used.
    Args:
        df_tbl2sync (Row): config row
        sync_rec (dict): receives the warning, may be None
        lg (logging.Logger): logging handle
    Returns:
        str: 'table' or 'incremental'
    """
    value = getattr(df_tbl2sync, "dedup_scope", None)
    if not has_value(value):
        return "table"
    scope = str(value).strip().lower()
    if scope in DEDUP_SCOPES:
        return scope
    add_sync_warning(sync_rec, lg, f"dedup_scope '{value}' for {df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}."
                                   f"{df_tbl2sync.target_table} is not valid ({' or '.join(DEDUP_SCOPES)}); "
                                   f"the whole table is de-duplicated.")
    return "table"


def get_last_dedup_start(dif_spark: SparkSession, log_table: Optional[str], target_catalog: str, target_schema: str,
                         target_table: str, lg: Optional[logging.Logger] = None) -> Optional[datetime]:
    """
    Start of the latest completed sync of a table in the run log table. A completed table record means its de-dup
    succeeded (a failed de-dup fails the table), so every row inserted before that start has been de-duplicated.
    Args:
        dif_spark (SparkSession): Active Spark session
        log_table (str): run log table, or None
        target_catalog (str), target_schema (str), target_table (str): the target table
        lg (logging.Logger): logging handle
    Returns:
        Optional[datetime]: UTC start, or None when there is no log table, no completed record, or the read failed
    """
    if not log_table:
        return None
    query_str = (f"SELECT unix_micros(max(table_start_utc)) FROM {log_table} WHERE record_type = 'table' "
                 f"AND target_catalog = :target_catalog AND target_schema = :target_schema "
                 f"AND target_table = :target_table AND sync_status = 'completed'")
    df = exec_query(dif_spark, {}, query_str, lg, args={"target_catalog": target_catalog, "target_schema": target_schema,
                                                       "target_table": target_table})
    row = df.first() if df is not None else None
    if row is None or row[0] is None:
        return None
    return datetime.fromtimestamp(int(row[0]) / 1_000_000, tz=timezone.utc)


def set_dedup_scope(dif_spark: SparkSession, df_tbl2sync: Row, sync_rec: dict, log_table: Optional[str],
                    lg: Optional[logging.Logger] = None) -> None:
    """
    Decide this sync's de-dup scope (plan L15) before the table is loaded, and record it in sync_rec:
    dedup_scope ('table' or 'incremental') and dedup_since_utc (the cutoff, None for the whole table).
    'incremental' uses the start of the table's latest completed sync minus DEDUP_INCREMENTAL_MARGIN_MINUTES;
    without such a record (first run, no log table, failed read) the whole table is checked.
    Args:
        dif_spark (SparkSession): Active Spark session
        df_tbl2sync (Row): config row
        sync_rec (dict): the table's sync record
        log_table (str): run log table, or None
        lg (logging.Logger): logging handle
    """
    sync_rec["dedup_scope"], sync_rec["dedup_since_utc"] = "table", None
    if get_dedup_scope(df_tbl2sync, sync_rec, lg) != "incremental":
        return
    target = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
    last_start = get_last_dedup_start(dif_spark, log_table, df_tbl2sync.target_catalog, df_tbl2sync.target_schema,
                                      df_tbl2sync.target_table, lg)
    if last_start is None:
        log_message(lg, "info", f"dedup_scope incremental for {target}: no completed sync in the run log table "
                                f"{log_table or '(none)'}; the whole table is de-duplicated this time.")
        return
    sync_rec["dedup_scope"] = "incremental"
    sync_rec["dedup_since_utc"] = last_start - timedelta(minutes=DEDUP_INCREMENTAL_MARGIN_MINUTES)
    log_message(lg, "info", f"dedup_scope incremental for {target}: keys with a row inserted since "
                            f"{sync_rec['dedup_since_utc'].isoformat()} (latest completed sync started "
                            f"{last_start.isoformat()}, minus {DEDUP_INCREMENTAL_MARGIN_MINUTES} minutes).")


def print_run_summary(records: List[dict]) -> None:
    """
    Print the table records of a run as a short table in the job/notebook output (replaces the parsed log CSV).
    Args:
        records (List[dict]): table records of the run
    """
    columns = ["target_table", "sync_status", "load_type", "records_inserted", "dedup_rows_deleted",
               "tgt_table_record_count", "table_time_in_minutes", "error", "warnings"]
    if not records:
        print("Run summary: no tables were synced.")
        return
    df = pd.DataFrame([{**{c: r.get(c) for c in columns},
                        "target_table": ".".join(str(r.get(k)) for k in ("target_catalog", "target_schema", "target_table"))}
                       for r in records], columns=columns)
    df["warnings"] = df["warnings"].apply(lambda w: " | ".join(w) if w else None)
    print("Run summary:")
    print(df.to_string(index=False))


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


def find_duplicate_target_tables(config_rows: List[Row]) -> List[str]:
    """
    Target tables that more than one selected config row would load (fix plan 5.13). Names are compared
    case-insensitively, as Unity Catalog does.
    Args:
        config_rows (List[Row]): rows returned by source_system_init
    Returns:
        List[str]: duplicate target table names (catalog.schema.table) in config order, each with its row count,
                   e.g. ["bi_test.db_jobctl.tj30 (2 rows)"]; empty when there are none
    """
    counts, names = {}, {}
    for row in config_rows:
        name = f"{row.target_catalog}.{row.target_schema}.{row.target_table}"
        key = name.lower()
        counts[key] = counts.get(key, 0) + 1
        names.setdefault(key, name)
    return [f"{names[key]} ({count} rows)" for key, count in counts.items() if count > 1]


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
        minutes = round((datetime.now() - start).total_seconds() / 60, 2)
        if sync_rec is not None:
            sync_rec[metric] = minutes      # for the run log table (version 4)
        log_message(lg, "info", f"{label} for {target_table_name} completed: {metric} {minutes}")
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
    # No RETAIN clause: the table's delta.deletedFileRetentionDuration applies, 7 days by default (fix plan 5.17)
    all_ok &= run_step("VACUUM", f"VACUUM {target_table_name}", "vacuum_time_in_minutes")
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
    Target primary key column names in key order (target primary key columns that also exist in the source).
    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.
    Returns:
        List[str]: column names without quotes; empty if the table has no primary key
    """
    filter_by = func.col("src_column_name").isNotNull() & func.col("tgt_pk_column_name").isNotNull()
    rows = df_column_map.filter(filter_by).orderBy(func.col("tgt_pk_column_position")).select("tgt_pk_column_name").collect()
    return [row["tgt_pk_column_name"] for row in rows]


def build_dedup_queries(target_table_name: str, dup_view_name: str, pk_column_names: List[str], ts_column: str,
                        since_utc_micros: Optional[int] = None) -> dict:
    """
    Build the SQL statements used by dedup_target_table.

    Scope (version 4, plan L15): without since_utc_micros the whole table is checked, as in versions 2 and 3, so
    duplicates left by an earlier failed or skipped de-dup are removed by the next run (fix plan 2.5, owner
    2026-12-17). With since_utc_micros (dedup_scope 'incremental') only keys that have a row inserted at or after
    the cutoff are checked; the caller sets the cutoff so that it covers every row inserted since the last
    completed de-dup. A key is a duplicate when it has more than one row. For each duplicate key the copies older than the newest copy (by ts_column) are deleted.
    Copies that share the newest timestamp are kept and counted as ties, so a key never loses all its rows (D3).
    Only primary key columns and ts_column are compared (no cluster columns).

    The older copies are removed with MERGE ... WHEN MATCHED THEN DELETE (fix plan 2.6), not DELETE ... WHERE
    EXISTS: open-source Delta rejects any subquery in a DELETE condition, while both it and Databricks accept the
    MERGE. The view has one row per duplicate key, so each target row matches at most one view row.

    Duplicates are found with row_number() and max() over the key, never with GROUP BY <key> or DISTINCT <key>
    (fix plan 2.6, owner 2026-12-18). Target primary keys are declared RELY, so Databricks treats the key as
    unique and removes "GROUP BY <key> HAVING count(*) > 1" from the plan (it returned 0 on Dev bseg while
    6,380,728 older copies existed). The window functions are not rewritten.
    Args:
        target_table_name (str): fully qualified target table name
        dup_view_name (str): name of the temporary view
        pk_column_names (List[str]): primary key column names without quotes, in key order
        ts_column (str): quoted insert timestamp column, e.g. "`zdtim_created_utc`"
        since_utc_micros (int): version 4, dedup_scope 'incremental' (plan L15): only keys with a row whose
            ts_column is at or after this instant (UTC microseconds) are checked; every row of such a key is
            ranked, so the key's older copies are found wherever they are. None checks the whole table.
            The filter is an EXISTS on the key, not GROUP BY/DISTINCT, so the RELY key does not rewrite it.
            The cutoff is compared with the bare column (ts_column >= timestamp_micros(N)), not unix_micros(ts_column),
            so Delta can skip files by the column's min/max statistics (Dev run 554047469043594: the function form
            scanned and shuffled all 15.4B rows of pra_acct_doc).
    Returns:
        dict: "view", "stats" and "merge" SQL statements
    """
    quoted = [f"`{c}`" for c in pk_column_names]
    pk_list = ", ".join(quoted)
    tgt_pk_list = ", ".join(f"tgt.{c}" for c in quoted)

    def join(left: str, right: str) -> str:
        return " AND ".join(f"{left}.{c} = {right}.{c}" for c in quoted)

    keys_filter = ""
    if since_utc_micros is not None:
        keys_filter = f"""
            WHERE EXISTS (
                SELECT 1 FROM {target_table_name} AS new
                WHERE new.{ts_column} >= timestamp_micros({int(since_utc_micros)})
                  AND {join("tgt", "new")}
            )"""
    # every row with its rank in its key (newest first) and the key's newest timestamp
    ranked = f"""
            SELECT {tgt_pk_list}, tgt.{ts_column} AS dif_row_ts,
                   row_number() OVER (PARTITION BY {tgt_pk_list} ORDER BY tgt.{ts_column} DESC) AS dif_rn,
                   max(tgt.{ts_column}) OVER (PARTITION BY {tgt_pk_list}) AS dif_max_ts
            FROM {target_table_name} AS tgt{keys_filter}"""
    # one row per key that has more than one row (its second-newest row), with the key's newest timestamp
    view = f"""
        CREATE OR REPLACE TEMPORARY VIEW {dup_view_name} AS
        SELECT {pk_list}, dif_max_ts
        FROM ({ranked}
        )
        WHERE dif_rn = 2
    """
    # rows older than their key's newest copy, and keys whose two newest rows share the newest timestamp
    stats = f"""
        SELECT count_if(dif_rn > 1 AND dif_row_ts < dif_max_ts) AS rows_to_delete,
               count_if(dif_rn = 2 AND dif_row_ts = dif_max_ts) AS tied_keys
        FROM ({ranked}
        )
    """
    merge = f"""
        MERGE INTO {target_table_name} AS tgt
        USING {dup_view_name} AS dup
        ON {join("tgt", "dup")}
           AND tgt.{ts_column} < dup.dif_max_ts
        WHEN MATCHED THEN DELETE
    """
    return {"view": view, "stats": stats, "merge": merge}


def dedup_target_table(dif_spark: SparkSession, df_tbl2sync: Row, df_column_map, lg: logging.Logger = None,
                       sync_rec: Optional[dict] = None) -> bool:
    """
    Remove duplicate rows by primary key from the target table, keeping the newest copy of each key.
    Runs on every sync, also when no rows were loaded (fix plan 2.5). The scope comes from
    sync_rec["dedup_since_utc"] (version 4, plan L15), set by set_dedup_scope: None checks the whole table;
    a cutoff (dedup_scope 'incremental') checks only keys with a row inserted at or after it.
    Copies that share the newest timestamp are kept and logged as ties (see build_dedup_queries).
    Args:
        dif_spark (SparkSession): Active Spark session
        df_tbl2sync (Row): Row containing table synchronization metadata
        df_column_map (DataFrame): DataFrame containing column mapping information.
        lg (logging.Logger): Logger for logging task status and errors
        sync_rec (dict): sync record; read: dedup_since_utc (None or missing: whole table); written:
                         dedup_rows_deleted, dedup_tied_keys, dedup_time_in_minutes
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
            # A keyed table without its insert audit column cannot be de-duplicated, so duplicates would pile up
            # unseen: fail the table instead of skipping (fix plan 5.19)
            sync_rec["error"] = (f"dedup_target_table: no insert audit column in {target_table_name}; "
                                 f"the table has a primary key and cannot be de-duplicated")
            log_message(lg, "error", f"No insert audit column for table {target_table_name}, which has a primary key; "
                                     f"deduplication is not possible and the table fails.")
            return False

        # "tgt" is the table being deduped, "dup" is the view of its duplicate keys with their newest timestamp
        # dedup_scope 'incremental' (plan L15): sync_sap_data_to_raw sets dedup_since_utc from the run log table
        since = to_utc_datetime(sync_rec.get("dedup_since_utc"))
        since_micros = int(since.timestamp() * 1_000_000) if since is not None else None
        queries = build_dedup_queries(target_table_name, dup_view_name, pk_column_names, ts_column, since_micros)

        start_datetime = datetime.now()
        log_message(lg, "info", f"Deduplication for {target_table_name} started"
                                + (f": keys with a row inserted since {since.isoformat()} (dedup_scope incremental)."
                                   if since is not None else ": whole table."))

        # Step 1: view of the duplicate keys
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

        # Step 3: delete the older copies (MERGE ... WHEN MATCHED THEN DELETE, fix plan 2.6)
        if rows_to_delete > 0:
            query_str = queries["merge"]
            exec_query(dif_spark, {}, query_str, lg, raise_on_error=True)
            operation_metrics = get_operation_metrics_on_target_table(dif_spark, target_table_name, "MERGE", lg)
            sync_rec["dedup_rows_deleted"] = int(operation_metrics.get("numTargetRowsDeleted", rows_to_delete) or 0)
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
        sync_rec["dedup_time_in_minutes"] = round((datetime.now() - start_datetime).total_seconds() / 60, 2)
        log_message(lg, "info", f"Deduplication for {target_table_name} completed: dedup_time_in_minutes "
                                f"{sync_rec['dedup_time_in_minutes']}")
        return True
    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        log_message(lg, "error", f"Function: {function_name} Query: {query_str} Error: {err_text}")
        return False


def describe_clustering(dif_spark: SparkSession, table_name: str, lg: Optional[logging.Logger] = None) -> Optional[str]:
    """
    The table's liquid clustering as text for the run log table: "AUTO", the key list, or "NONE".
    Args:
        dif_spark (SparkSession): Active Spark session
        table_name (str): fully qualified table name
        lg (logging.Logger): logging handle
    Returns:
        Optional[str]: "AUTO", e.g. "GJAHR, RBUKRS", "NONE", or None when it cannot be read
    """
    current = get_table_clustering(dif_spark, table_name, lg)
    if current is None:
        return None
    auto, columns = current
    return "AUTO" if auto else (", ".join(columns) if columns else "NONE")


def sync_sap_data_to_raw(dif_spark, catalog_name, source_type, source_system, data_sync_category, data_sync_frequency):
    """
    Synchronizes SAP data to raw storage.
    Logging (version 4, plan L1-L11): every log line goes to the job/notebook output and into the run log table
    named in source_system.dif_logs_table_name: one "table" record per processed config row, written after its
    housekeeping, and one "run" record at the end, also when the run stops before any table. Records older than
    LOG_RETENTION_DAYS are then deleted for this run's parameters. No log file is written.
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
    run_start = datetime.now(timezone.utc)
    run_info = {"run_id": str(uuid.uuid4()), "source_type": source_type, "source_system": source_system,
                "run_data_sync_category": data_sync_category, "run_data_sync_frequency": data_sync_frequency,
                "job_id": None, "job_run_id": None, "task_run_id": None, "run_by": None}
    lg, buffer = setup_logging('INFO', f"dif.{run_info['run_id']}")
    function_name = inspect.currentframe().f_code.co_name
    scope_name = f"{source_type}-{source_system}"
    log_table = None
    failed_tables, table_records, run_messages, run_warnings = [], [], [], []
    tables_total = 0
    run_error = None
    status = False

    def take_run_lines():
        if buffer is not None:
            run_messages.extend(buffer.take())

    try:
        # Check the run parameters before they are used in the secret scope or SQL (fix plan 5.10). With invalid
        # parameters the config cannot be read, so the run is only reported in the job output.
        parameter_error = validate_run_parameters(catalog_name, source_type, source_system, data_sync_category,
                                                  data_sync_frequency)
        if parameter_error:
            run_error = f"Invalid run parameter(s): {parameter_error}. No tables were synced."
            log_message(lg, "error", f"{function_name}: {run_error}")
            return False

        run_info.update(get_run_context(dif_spark))
        log_table = get_dif_logs_table_name(dif_spark, catalog_name, source_type, source_system, lg)
        log_message(lg, "info", f"Data sync run {run_info['run_id']} for SourceType: {source_type}, SourceSystem: "
                                f"{source_system}, Category: {data_sync_category}, Frequency: {data_sync_frequency}; "
                                f"run log table: {log_table or 'none'}")

        # Get JDBC options for the source system
        jdbc_options = get_source_system_option(scope_name)

        # Initialize sync collection
        df_sync_collection = source_system_init(dif_spark, catalog_name, source_type,
                                                source_system, data_sync_category,
                                                data_sync_frequency)
        if not df_sync_collection:
            run_error = "No tables found for synchronization."
            log_message(lg, "error", f"{function_name}: {run_error}")
            return False
        tables_total = len(df_sync_collection)

        # Validate audit_columns once for the run (fix plan 3.4); every table needs it
        audit_columns_error = validate_audit_columns(getattr(df_sync_collection[0], "audit_columns", None))
        if audit_columns_error:
            run_error = (f"Invalid source_system.audit_columns for SourceSystem {source_system}: {audit_columns_error}. "
                         f"No tables were synced.")
            log_message(lg, "error", run_error)
            return False

        # Two selected config rows must not load the same target table (fix plan 5.13, owner 2026-12-17)
        duplicate_targets = find_duplicate_target_tables(df_sync_collection)
        if duplicate_targets:
            run_error = (f"Duplicate config rows: more than one row in {catalog_name}.{source_type}_source_table loads "
                         f"{', '.join(duplicate_targets)}. Fix the config; no tables were synced.")
            log_message(lg, "error", run_error)
            return False

        log_message(lg, "info", f"Data sync started for SourceType: {source_type}, SourceSystem: {source_system}, "
                                f"Category: {data_sync_category}, Frequency: {data_sync_frequency}")

        # Process each table in the sync collection
        for df_tbl2sync in df_sync_collection:
            take_run_lines()                # lines so far belong to the run record; the table's lines start here
            table_identifier = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
            sync_rec = init_sync_rec(df_tbl2sync)
            sync_rec["table_start_utc"] = datetime.now(timezone.utc)
            log_message(lg, "info", f"Sync started for table: {table_identifier}")

            # Validate computed columns JSON if available
            if df_tbl2sync.computed_column and validate_source_system_table_data(df_tbl2sync.computed_column, lg):
                log_message(lg, "error", f"Invalid computed column JSON for table: {table_identifier}")
                sync_rec["error"] = "Invalid computed_column JSON"
                sync_rec["failed_step"] = "validate computed_column"
                table_ok = False
            else:
                # before the load, so this run's own failed sync can never become the cutoff (plan L15)
                set_dedup_scope(dif_spark, df_tbl2sync, sync_rec, log_table, lg)
                table_ok = load_data_from_source_system(dif_spark, jdbc_options, df_tbl2sync, sync_rec, lg)

            if table_ok:
                # Housekeeping after the load, de-dup and post-sync SQL, only when they succeeded (fix plan D7).
                # A failure is a warning, not a table failure.
                if not vacuum_and_optimize(dif_spark, df_tbl2sync, lg, sync_rec):
                    add_sync_warning(sync_rec, lg, f"Housekeeping (OPTIMIZE/VACUUM) did not complete for table: "
                                                   f"{table_identifier} (see log_messages).")
                sync_rec["clustering_after"] = describe_clustering(dif_spark, table_identifier, lg)
                log_message(lg, "info", f"Sync completed for table: {table_identifier}")
            else:
                log_message(lg, "error", f"Sync Error: Failed to sync data to target table: {table_identifier}")
                failed_tables.append(table_identifier)

            # One record per table, after housekeeping (plan L4)
            sync_rec["sync_status"] = "completed" if table_ok else "failed"
            sync_rec["table_end_utc"] = datetime.now(timezone.utc)
            sync_rec["table_time_in_minutes"] = round(
                (sync_rec["table_end_utc"] - sync_rec["table_start_utc"]).total_seconds() / 60, 2)
            record = build_table_record(df_tbl2sync, sync_rec, run_info, buffer.take() if buffer is not None else [])
            table_records.append(record)
            if not write_log_records(dif_spark, log_table, [record], lg):
                run_warnings.append(f"The record of table {table_identifier} was not written to the run log table.")

        log_message(lg, "info", f"Data sync completed for SourceType: {source_type}, SourceSystem: {source_system}, "
                                f"Category: {data_sync_category}, Frequency: {data_sync_frequency}. "
                                f"Tables: {tables_total}, failed: {len(failed_tables)}")
        if failed_tables:
            run_error = f"Failed tables: {', '.join(failed_tables)}"
            log_message(lg, "error", run_error)
            return False
        status = True
        return True
    except Exception as e:
        run_error = f"Error during sync process: {e}"
        log_message(lg, "error", f"{function_name}: {run_error}")
        return False

    finally:
        # The run record is written last, also when the run stopped early; then the retention DELETE and the
        # printed summary. None of this changes the return value or hides an exception.
        try:
            take_run_lines()
            run_record = build_run_record(run_info, "completed" if status else "failed", run_start,
                                          datetime.now(timezone.utc), tables_total, failed_tables, run_error,
                                          run_warnings, run_messages)
            write_log_records(dif_spark, log_table, [run_record], lg)
            delete_old_log_records(dif_spark, log_table, run_info, lg)
            print_run_summary(table_records)
        except Exception as err_text:
            print(f"{function_name}: could not finish the run log: {err_text}")
        finally:
            close_logging(lg)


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

import inspect
import logging, re, json, os, boto3, threading
import pandas as pd
from concurrent.futures import ThreadPoolExecutor, as_completed
from itertools import groupby
from typing import Optional, Any
from databricks.sdk.runtime import dbutils
from delta.tables import DeltaTable
from datetime import datetime, timedelta
from pyspark.sql import Row, functions as func, DataFrame, SparkSession
from pyspark.sql.window import Window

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
        query = f"select s.source_type, s.target_catalog, s.target_schema, s.audit_columns, s.special_character_substitution, s.s3bucket_log_path, t.* from {catalog_name}.config.{source_type}_source_table as t inner join {catalog_name}.config.source_system as s on t.source_system = s.source_system where s.source_type = '{source_type}' and s.source_system = '{source_system}' and  ifnull(t.data_sync_category, '%') like '{data_sync_category}' and ifnull(t.data_sync_frequency, '%') like '{data_sync_frequency}' and t.suspend_sync = false order by t.sync_order, t.target_table"
        df = dif_spark.sql(query)
        rows = df.collect()
        return rows if rows else None  # Return None if empty
    except Exception as err_text:
        print(f"{err_text}")
        return None


def create_timestamp_table(dif_spark: SparkSession, df_tbl2sync: Row, catalog_name: str, lg: logging.Logger) -> bool:
    """
    Creates the timestamp table if it does not exist.

    Args:
        dif_spark (SparkSession): Active Spark session.
        df_tbl2sync (Row): Row containing table details.
        catalog_name (str): Name of catalog where the timestamp table is to be created.
        lg (logging.logger): logging handle.

    Returns:
        bool: True or False.
    """
    table_name = f"{catalog_name}.sync_ts.{df_tbl2sync.source_type}_{df_tbl2sync.source_system}_timestamps"

    # SQL to create table
    create_query = f"""
    CREATE TABLE IF NOT EXISTS {table_name} (
        target_catalog STRING, 
        target_schema STRING, 
        target_table STRING, 
        timestamp1 STRING, 
        timestamp2 STRING, 
        zdtim_created_utc TIMESTAMP NOT NULL, 
        zdtim_updated_utc TIMESTAMP NOT NULL
    )
    """
    try:
        dif_spark.sql(create_query)

        # Check if table already has the properties set
        dif_spark.sql(f"ALTER TABLE {table_name} SET TBLPROPERTIES('delta.feature.allowColumnDefaults' = 'supported')")
        dif_spark.sql(f"ALTER TABLE {table_name} ALTER COLUMN zdtim_created_utc SET DEFAULT current_timestamp()")
        dif_spark.sql(f"ALTER TABLE {table_name} ALTER COLUMN zdtim_updated_utc SET DEFAULT current_timestamp()")
        return True
    except Exception as err_text:
        lg.error(f"Error creating or configuring table {table_name}: {err_text}")
        return False


def read_timestamp_value(dif_spark: SparkSession, df_tbl2sync: Row, catalog_name: str, sync_rec: dict,
                         lg: logging.Logger) -> bool:
    """
    Read and save timestamp values in the 'sync_rec' dictionary

    Args:
        dif_spark (SparkSession): Active Spark session.
        df_tbl2sync (Row): Row containing table details.
        catalog_name (str): Name of catalog where the timestamp table is to be created.
        sync_rec (dict): Dictionary to store timestamp values.
        lg (logging.logger): logging handle.

    Returns:
        bool: True or False
    """
    table_name = f"{catalog_name}.sync_ts.{df_tbl2sync.source_type}_{df_tbl2sync.source_system}_timestamps"
    query = f"""
    SELECT timestamp1, timestamp2 
    FROM {table_name}
    WHERE target_catalog = '{df_tbl2sync.target_catalog}'
      AND target_schema = '{df_tbl2sync.target_schema}'
      AND target_table = '{df_tbl2sync.target_table}'
    """
    try:
        row = dif_spark.sql(query).first()
        if row:
            sync_rec['target_timestamp1'] = row['timestamp1']
            sync_rec['target_timestamp2'] = row['timestamp2']
        else:
            sync_rec['target_timestamp1'] = None
            sync_rec['target_timestamp2'] = None
        return True
    except Exception as err_text:
        lg.error(f"Error executing query: {query} | Error: {err_text}")
        return False


def write_timestamp_value(dif_spark: SparkSession, df_tbl2sync: Row, catalog_name: str, sync_rec: dict,
                          lg: logging.Logger) -> bool:
    """
    Writes or updates timestamp values in the sync_ts table using a MERGE statement.

    The function either updates existing records with new timestamp values or inserts new records
    if no matching record is found. It ensures data integrity by handling NULL values properly.

    Args:
        dif_spark (SparkSession): Active Spark session used to execute SQL commands.
        df_tbl2sync (Row): Row object containing metadata like source_type, source_system,
                           target_catalog, target_schema, and target_table.
        catalog_name (str): Name of the catalog to locate the sync_ts table.
        sync_rec (dict): Dictionary containing 'source_timestamp1' and 'source_timestamp2'.
        lg (logging.Logger): Logger object for logging errors and info messages.

    Returns:
        bool: True if the MERGE operation was successful, False otherwise.
    """
    # Construct table name for better readability
    table_name = f"{catalog_name}.sync_ts.{df_tbl2sync.source_type}_{df_tbl2sync.source_system}_timestamps"
    try:
        # Safely handle NULL values and properly format timestamps
        source_timestamp1 = f"'{sync_rec['source_timestamp1']}'" if sync_rec['source_timestamp1'] and sync_rec[
            'source_timestamp1'] != "None" else "NULL"
        source_timestamp2 = f"'{sync_rec['source_timestamp2']}'" if sync_rec['source_timestamp2'] and sync_rec[
            'source_timestamp2'] != "None" else "NULL"

        # Build the MERGE SQL query
        query = f"""
        MERGE INTO {table_name} AS tgt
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
        dif_spark.sql(query)
        return True
    except Exception as err_text:
        lg.error(f"Error executing MERGE query for table {table_name}: {err_text}")
        return False


def get_source_system_option(scope_name: str) -> dict:
    """
    Retrieves source system options based on the provided scope name.

    Args:
        scope_name (str): Name of the secret scope.

    Returns:
        dict: Connection options for the source system.

    """
    # Handle Snowflake separately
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


def load_source_table_columns(dif_spark: SparkSession, jdbc_options: dict, df_tbl2sync: Row) -> Optional[DataFrame]:
    """
    Loads column metadata from the source table via JDBC.

    Args:
        dif_spark (SparkSession): Active Spark session.
        jdbc_options (dict): JDBC connection options.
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
    df = dif_spark.read.format("jdbc").options(**jdbc_options).option("query", query).load()
    if df.isEmpty():
        return None

    df = df.withColumn("src_column_alias", func.col("src_column_name"))
    ## apply renaming only when special characters are found
    if df_tbl2sync.special_character_substitution:
        df = replace_special_character(df_tbl2sync.special_character_substitution, df, column_name='src_column_alias')
    return df


def load_target_table_cluster_columns(dif_spark: SparkSession, target_table_name: str, lg: logging.Logger) -> Optional[
    DataFrame]:
    """
    Extracts clustering columns from the target table metadata.

    Args:
        dif_spark (SparkSession): Active Spark session.
        target_table_name (str): Fully qualified target table name.
        lg (logging.Logger): Logger object for logging errors and info messages.

    Returns:
        Optional[DataFrame]: DataFrame containing clustering column names and positions,
                             or None if no clustering columns exist.
    """

    # Execute the DESCRIBE EXTENDED query
    query = f"DESCRIBE EXTENDED {target_table_name}"

    try:
        df = dif_spark.sql(query)
    except Exception as err_text:
        lg.error(f"Failed to execute query: {query}. Error: {err_text}")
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
        lg (logging.Logger): Logger object for logging errors and info messages.
    Returns:
        Optional[DataFrame]: DataFrame containing target table columns and metadata,
                             or None if the table does not exist.
    """

    # Load clustering columns
    target_table_name = f"{df_tbl.target_catalog}.{df_tbl.target_schema}.{df_tbl.target_table}"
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
    except Exception as err_text:
        lg.error(f"Failed to execute query: {query}. Error: {err_text}")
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


def if_target_table_exists(dif_spark: SparkSession, df_tbl2sync: Row, lg: logging.Logger) -> int:
    """
    Checks if the target table exists in the system's information schema.

    The function queries the system.information_schema.tables to determine if a table with the specified
    catalog, schema, and table name exists.

    Args:
        dif_spark (SparkSession): Active Spark session to execute SQL commands.
        df_tbl2sync (Row): Row object containing target_catalog, target_schema, and target_table.
        lg (logging.Logger): Logger object for logging errors and info messages.

    Returns:
        int:
            1 if the table exists,
            0 if the table does not exist,
           -1 if there was an error during execution.
    """
    # Build the SQL query
    query = f"""
    SELECT 1 AS table_exists 
    FROM system.information_schema.tables 
    WHERE table_catalog = '{df_tbl2sync.target_catalog}'
      AND table_schema = '{df_tbl2sync.target_schema}'
      AND table_name = '{df_tbl2sync.target_table}'
    """
    try:
        result = dif_spark.sql(query).first()
        if result:
            # Table exists
            return 1
        else:
            # Table does not exist
            return 0
    except Exception as err_text:
        lg.error(f"Error checking table existence: {err_text}")
        return -1


def if_target_table_pkey_exists(dif_spark: SparkSession, df_tbl2sync: Row, lg: logging.Logger) -> int:
    """
    Checks if the target table has a primary key defined.

    The function queries the system.information_schema.table_constraints and key_column_usage
    to determine if a PRIMARY KEY constraint exists for the specified table.

    Args:
        dif_spark (SparkSession): Active Spark session to execute SQL commands.
        df_tbl2sync (Row): Row object containing target_catalog, target_schema, and target_table.
        lg (logging.Logger): Logger object for logging errors and info messages.

    Returns:
        int:
            1 if the primary key exists,
            0 if the primary key does not exist,
           -1 if there was an error during execution.
    """
    # Build the SQL query to check for primary key existence
    query = f"""
    SELECT DISTINCT 1 AS pkey_exists
    FROM system.information_schema.table_constraints tc
    LEFT JOIN system.information_schema.key_column_usage kcu 
        ON tc.table_catalog = kcu.table_catalog 
        AND tc.table_schema = kcu.table_schema 
        AND tc.table_name = kcu.table_name 
        AND tc.constraint_name = kcu.constraint_name
    WHERE tc.table_catalog = '{df_tbl2sync.target_catalog}'
      AND tc.table_schema = '{df_tbl2sync.target_schema}'
      AND tc.table_name = '{df_tbl2sync.target_table}'
      AND tc.constraint_type = 'PRIMARY KEY'
    """
    try:
        result = dif_spark.sql(query).first()
        if result:
            # Primary key exists for table
            return 1
        else:
            # No primary key found for table
            return 0
    except Exception as err_text:
        lg.error(f"Error checking primary key existence: {err_text}")
        return -1


def set_delta_table_properties(dif_spark: SparkSession, df_tbl2sync: Row, lg: logging.Logger) -> bool:
    """
    Sets various Delta table properties to optimize table behavior.

    The function applies multiple table properties to a Delta table, including enabling column defaults,
    optimizing write behavior, enabling deletion vectors, and other performance improvements.

    Args:
        dif_spark (SparkSession): Active Spark session to execute SQL commands.
        df_tbl2sync (Row): Row object containing target_catalog, target_schema, and target_table.
        lg (logging.Logger): Logger object for logging errors and info messages.

    Returns:
        bool: True if all table properties were successfully set, False otherwise.
    """
    # Build table identifier for cleaner code
    table_name = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
    # Define the table properties to set
    table_properties = {
        "delta.feature.allowColumnDefaults": "'supported'",
        "delta.dataSkippingNumIndexedCols": "'-1'",
        "delta.ColumnMapping.Mode": "'name'",
        "delta.autoOptimize.optimizeWrite": "'true'",
        "delta.enableDeletionVectors": "'true'"
    }
    try:
        # Apply each property in a loop
        for prop, value in table_properties.items():
            query = f"ALTER TABLE {table_name} SET TBLPROPERTIES('{prop}' = {value})"
            dif_spark.sql(query)
        return True
    except Exception as err_text:
        lg.error(f"Error setting Delta table properties for {table_name}: {err_text}")
        return False


def set_target_table_properties(dif_spark: SparkSession, jdbc_options: dict, df_tbl2sync: Row,
                                lg: logging.Logger) -> bool:
    """
    Sets tags for columns in the target table based on metadata from the source table.

    This function reads metadata from a source table using JDBC, optionally applies special character
    substitution, and sets tags for each column in the target table with relevant metadata like ROLLNAME,
    DOMNAME, and CHECKTABLE.

    Args:
        dif_spark (SparkSession): Active Spark session for executing SQL and reading data.
        jdbc_options (dict): JDBC connection options for reading source metadata.
        df_tbl2sync (Row): Row object containing source and target table details.
        lg (logging.Logger): Logger object for logging errors and information.

    Returns:
        bool: True if all column tags were set successfully, False otherwise.
    """
    try:
        # Build the metadata query
        query = f"""
        SELECT FIELDNAME, DDTEXT, ROLLNAME, DOMNAME, CHECKTABLE 
        FROM {df_tbl2sync.source_schema}.DD03VT 
        WHERE DDLANGUAGE = 'E' AND TABNAME = '{df_tbl2sync.source_table}' 
        ORDER BY FIELDNAME
        """
        # Read metadata using JDBC
        df = dif_spark.read.format("jdbc").options(**jdbc_options).option("query", query).load()
        # Apply special character substitution if needed
        if df_tbl2sync.special_character_substitution:
            df = replace_special_character(df_tbl2sync.special_character_substitution, df, 'FIELDNAME')
        # Build the table identifier
        table_name = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
        # Set tags for columns
        for row in df.collect():
            tags = []
            if row.ROLLNAME:
                tags.append(f'"ROLLNAME" = "{row.ROLLNAME}"')
            if row.DOMNAME:
                tags.append(f'"DOMNAME" = "{row.DOMNAME}"')
            if row.CHECKTABLE:
                tags.append(f'"CHECKTABLE" = "{row.CHECKTABLE}"')
            if tags:
                tags_str = ', '.join(tags)
                alter_query = f"""ALTER TABLE {table_name} ALTER COLUMN {row.FIELDNAME} SET TAGS ({tags_str});"""
                dif_spark.sql(alter_query)
        return True
    except Exception as err_text:
        lg.error(f"Error setting target table properties: {err_text}")
        return False


def add_additional_columns(dif_spark: SparkSession, df_tbl2sync: Row, column_type: str, lg: logging.Logger) -> bool:
    """
    Adds additional columns (computed or audit) to the target table based on provided specifications.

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

    except json.JSONDecodeError as e:
        lg.error(f"Error decoding JSON for {column_type}: {e}")
        return False

    # If there are no columns to process, exit early
    if not column_specs:
        return True
    table_name = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
    # Process each column specification
    try:
        for col_spec in column_specs:
            tgt_column = col_spec.get('tgt_column')
            tgt_column_type = col_spec.get('tgt_column_type')
            tgt_column_comment = col_spec.get('tgt_column_comment', '')
            tgt_column_nullability = col_spec.get('tgt_column_nullability')
            tgt_column_default = col_spec.get('tgt_column_default')

            if tgt_column:
                # Add the column
                add_column_sql = f"""
                ALTER TABLE {table_name}
                ADD COLUMN {tgt_column} {tgt_column_type}
                COMMENT "{tgt_column_comment}";
                """
                dif_spark.sql(add_column_sql)

                # Set nullability if specified
                if tgt_column_nullability:
                    nullability_sql = f"""
                    ALTER TABLE {table_name}
                    ALTER COLUMN {tgt_column}
                    SET {tgt_column_nullability};
                    """
                    dif_spark.sql(nullability_sql)

                # Set default value if specified
                if tgt_column_default:
                    default_sql = f"""
                    ALTER TABLE {table_name}
                    ALTER COLUMN {tgt_column}
                    SET DEFAULT {tgt_column_default};
                    """
                    dif_spark.sql(default_sql)
        return True
    except Exception as err_text:
        lg.error(f"Error adding/modifying columns in table {table_name}: {err_text}")
        return False


def create_target_table(dif_spark: SparkSession, jdbc_options: dict, df_tbl2sync: Row, df_src: DataFrame, lg) -> bool:
    """
    Creates a target table in Spark based on the source DataFrame and metadata.

    This function:
    - Constructs the target table schema based on source DataFrame.
    - Creates the target table.
    - Sets table comments.
    - Applies post-creation SQL, Delta table properties, additional columns (computed & audit), and column tags.

    Args:
        dif_spark (SparkSession): Active Spark session.
        jdbc_options (dict): JDBC options for metadata extraction.
        df_tbl2sync (Row): Metadata for source and target tables.
        df_src (DataFrame): Source DataFrame used to define target schema.
        lg (logging.Logger): Logger object for logging.

    Returns:
        bool: True if the table was created and configured successfully, False otherwise.
    """
    try:
        # Construct table columns DDL from source DataFrame
        src_columns = df_src.collect()
        tab_columns = ", ".join(
            src_col.src_column_alias + "    " + src_col.tgt_data_type + "    " + src_col.tgt_null_status + "    COMMENT '" + (src_col.src_column_comment or "").replace(
                "'", "\\'").replace('"', '\\"') + "'" for src_col in src_columns)

        # Create target table
        table_name = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
        create_table_sql = f"CREATE TABLE {table_name} ({tab_columns})"
        dif_spark.sql(create_table_sql)

        # Fetch table comment from source metadata
        query = f"""
        SELECT ddtext 
        FROM {df_tbl2sync.source_schema}.DD02T 
        WHERE DDLANGUAGE = 'E' AND tabname = '{df_tbl2sync.source_table}' 
        LIMIT 1 OFFSET 0
        """
        df = dif_spark.read.format("jdbc").options(**jdbc_options).option("query", query).load()
        tab_comment = df.first()
        tbl_comment = tab_comment[0] if tab_comment else None
        # Set table comment if exists
        if tbl_comment:
            tbl_comment_cleaned = tbl_comment.replace("'", "\\'").replace('"', '\\"')
            set_comment_sql = f"ALTER TABLE {table_name} SET TBLPROPERTIES('comment' = '{tbl_comment_cleaned}')"
            dif_spark.sql(set_comment_sql)

        # Apply post-creation SQL if provided
        if df_tbl2sync.post_creation_sql:
            dif_spark.sql(df_tbl2sync.post_creation_sql)

        # Set Delta table properties
        if not set_delta_table_properties(dif_spark, df_tbl2sync, lg):
            return False

        # Add computed columns
        if not add_additional_columns(dif_spark, df_tbl2sync, column_type='computed columns', lg=lg):
            return False

        # Add audit columns
        if not add_additional_columns(dif_spark, df_tbl2sync, column_type='audit columns', lg=lg):
            return False

        # Set target table properties (tags, etc.)
        if not set_target_table_properties(dif_spark, jdbc_options, df_tbl2sync, lg):
            return False
        return True
    except Exception as err_text:
        lg.error(f"Error creating target table: {err_text}")
        return False


def create_target_table_pkey(dif_spark: SparkSession, df_tbl2sync: Row, df_src: DataFrame, lg: logging.Logger) -> bool:
    # noinspection GrazieInspection
    """
        Adds a primary key constraint to the target table based on source DataFrame metadata.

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
    try:
        # Filter and sort primary key columns efficiently without collecting unnecessary data
        pkey_cols_df = df_src.filter(func.col("src_pk_column_name").isNotNull()) \
            .orderBy("src_pk_column_position") \
            .select("src_pk_column_name")

        # Extract primary key column names
        pkey_cols = [row["src_pk_column_name"] for row in pkey_cols_df.collect()]

        if pkey_cols:
            # Join the primary key columns for SQL
            pkey = ", ".join(pkey_cols)

            # Build the ALTER TABLE SQL statement
            table_name = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
            sql = f"ALTER TABLE {table_name} ADD PRIMARY KEY ({pkey}) RELY"

            # Log and execute the SQL statement
            dif_spark.sql(sql)
        else:
            lg.info(f"No primary key columns found for table {df_tbl2sync.target_table}.")
        return True
    except Exception as err_text:
        lg.error(f"Error adding primary key to table {df_tbl2sync.target_table}: {err_text}")
        return False


def build_column_map(df_tbl2sync: Row, df_src: DataFrame, df_tgt: DataFrame, lg: logging.Logger) -> Optional[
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

    # # Load target table columns
    # df_tgt = load_target_table_columns(dif_spark, df_tbl2sync, lg)
    # if df_tgt is None:
    #     return None  # Return None if the target table does not exist
    #
    # df_tgt = df_tgt.cache()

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

    except Exception as err_text:
        function_name = inspect.currentframe().f_code.co_name
        lg.error(f"Error in {function_name}: {err_text}")
        return None
    # finally:
    #     # Ensure unpersist() occurs even if an error happens
    #     df_src.unpersist()
    #     df_tgt.unpersist()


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


def get_stg_tbl_all_cols(df_column_map: DataFrame) -> str:
    """
    Constructs a comma-separated list of all columns (main and computed) from the staging table.

    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.

    Returns:
        str: A comma-separated string of column aliases, or an empty string if no columns exist.
    """
    # Return empty string if DataFrame is empty or None
    if not df_column_map or df_column_map.rdd.isEmpty():
        return ""

    # Combine main and computed columns in a single pass
    try:
        # Select necessary columns to minimize data shuffling
        selected_df = df_column_map.select(
            "src_column_alias",
            "src_column_name",
            "src_column_expression",
            "tgt_column_name",
            "tgt_column_position"
        )

        # Filter and sort DataFrame
        filtered_df = selected_df.filter(
            (func.col("tgt_column_name").isNotNull()) &
            (func.col("src_column_name").isNotNull() | func.col("src_column_expression").isNotNull())
        ).orderBy(func.col("tgt_column_position"))

        # Collect and build column list
        column_aliases = [row["src_column_alias"] for row in filtered_df.collect()]
        return ", ".join(column_aliases)

    except Exception as e:
        # Log the error or raise an exception based on the use case
        function_name = inspect.currentframe().f_code.co_name
        print(f"{function_name}: Error generating stage table column list: {e}")
        return ""


def get_tbl_all_cols(df_column_map: DataFrame, prefix: str) -> str:
    """
    Constructs a comma-separated list of all columns (main and computed) with a given prefix.

    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.
        prefix (str): The prefix to be added before each column (e.g., table alias).

    Returns:
        str: A comma-separated string of column names with prefixes, or an empty string if no columns exist.
    """
    # Return empty string if DataFrame is None or empty
    if not df_column_map or df_column_map.rdd.isEmpty():
        return ""

    try:
        # Select necessary columns to minimize data shuffling
        selected_df = df_column_map.select(
            "tgt_column_name",
            "src_column_name",
            "src_column_expression",
            "src_column_alias",
            "tgt_column_position"
        )

        # Filter and order the DataFrame for main and computed columns
        filtered_df = selected_df.filter(
            func.col("tgt_column_name").isNotNull() &
            (func.col("src_column_name").isNotNull() | func.col("src_column_expression").isNotNull())
        ).orderBy(func.col("tgt_column_position"))

        # Collect and construct the column list with prefix
        column_aliases = []
        for row in filtered_df.collect():
            if row["src_column_expression"] is not None:
                # Computed column
                column_aliases.append(f'{prefix}.{row["src_column_alias"]}')
            elif row["src_column_name"] is not None:
                # Main column
                column_aliases.append(f'{prefix}.{row["tgt_column_name"]}')

        # Join all column aliases into a single string
        return ", ".join(column_aliases)

    except Exception as e:
        # Log the error or handle as needed
        function_name = inspect.currentframe().f_code.co_name
        print(f"{function_name}: Error generating all columns list: {e}")
        return ""


def get_tbl_nonkey_cols(df_column_map: DataFrame, prefix: str) -> str:
    """
    Constructs a comma-separated list of non-key columns with a given prefix.

    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.
        prefix (str): The prefix to be added before each column (e.g., table alias).

    Returns:
        str: A comma-separated string of non-key column names with prefixes, or an empty string if no columns exist.
    """
    # Return empty string if DataFrame is None or empty
    if not df_column_map or df_column_map.rdd.isEmpty():
        return ""

    try:
        # Select necessary columns to minimize data shuffling
        selected_df = df_column_map.select("tgt_column_name", "tgt_pk_column_name", "src_column_name",
                                           "tgt_column_position")

        # Filter non-key columns where tgt_pk_column_name is NULL
        filtered_df = selected_df.filter(
            func.col("tgt_pk_column_name").isNull() &
            func.col("tgt_column_name").isNotNull() &
            func.col("src_column_name").isNotNull()
        ).orderBy(func.col("tgt_column_position"))

        # Collect and construct the list of non-key columns with prefix
        nonkey_columns = [f"{prefix}.{row['tgt_column_name']}" for row in filtered_df.collect()]

        # Join all non-key columns into a single string
        return ", ".join(nonkey_columns)
    except Exception as e:
        # Log the error or handle as needed
        function_name = inspect.currentframe().f_code.co_name
        print(f"{function_name}: Error generating non-key column list: {e}")
        return ""


def build_hash_expression(df_column_map: DataFrame, prefix: str) -> str:
    """
    Builds a hash expression using non-primary key columns from the DataFrame.

    The function constructs a comma-separated list of coalesced and cast columns, suitable for hash calculation.

    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.
        prefix (str): Prefix to be used for column references (e.g., table alias).

    Returns:
        str: A comma-separated string of coalesced and cast columns for hash calculation,
             or an empty string if no columns are available.
    """
    # Return empty string if DataFrame is None or empty
    if not df_column_map or df_column_map.rdd.isEmpty():
        return ""

    try:
        # Select necessary columns to minimize data shuffling
        selected_df = df_column_map.select("src_column_alias", "tgt_pk_column_name", "tgt_column_name",
                                           "src_column_name", "tgt_column_position")

        # Filter non-primary key columns
        filtered_df = selected_df.filter(
            func.col("tgt_pk_column_name").isNull() &
            func.col("tgt_column_name").isNotNull() &
            func.col("src_column_name").isNotNull()
        ).orderBy(func.col("tgt_column_position"))

        # Collect and construct the hash expression
        hash_expressions = [
            f"coalesce(cast({prefix}.{row['src_column_alias']} as string), '')"
            for row in filtered_df.collect()
        ]

        # Join all expressions into a single string
        return ", ".join(hash_expressions)

    except Exception as e:
        # Log the error or handle as needed
        function_name = inspect.currentframe().f_code.co_name
        print(f"{function_name}: Error building hash expression: {e}")
        return ""


def build_select_list(df_column_map: DataFrame) -> str:
    """
    Builds a SELECT list combining main and computed columns for SQL queries.

    The function constructs a comma-separated list of source columns and computed expressions
    with aliases, suitable for building dynamic SQL SELECT statements.

    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.

    Returns:
        str: A comma-separated string of columns for the SELECT list,
             or an empty string if no columns are available.
    """
    # Return empty string if DataFrame is None or empty
    if not df_column_map or df_column_map.rdd.isEmpty():
        return ""

    try:
        # Select necessary columns to minimize data shuffling
        selected_df = df_column_map.select("src_column_name", "src_column_expression", "src_column_alias",
                                           "tgt_column_name", "tgt_column_position")

        # Filter and order DataFrame for both main and computed columns
        filtered_df = selected_df.filter(
            func.col("tgt_column_name").isNotNull() &
            (func.col("src_column_name").isNotNull() | func.col("src_column_expression").isNotNull())
        ).orderBy(func.col("tgt_column_position"))

        # Collect and build SELECT list
        select_expression = []
        for row in filtered_df.collect():
            if row["src_column_expression"] is not None:
                # Computed column
                select_expression.append(f'{row["src_column_expression"]} as {row["src_column_alias"]}')
            elif row["src_column_name"] is not None:
                # Main column
                select_expression.append(f'src."{row["src_column_name"]}" as {row["src_column_alias"]}')

        # Join all expressions into a single SELECT list
        return ", ".join(select_expression)
    except Exception as e:
        # Log the error or handle as needed
        function_name = inspect.currentframe().f_code.co_name
        print(f"{function_name}: Error building select list: {e}")
        return ""


def build_join_clause(df_column_map: DataFrame) -> str:
    """
    Builds a SQL JOIN clause using primary key and cluster key columns.

    The function constructs an AND-separated list of join conditions
    between source and target tables based on key columns.

    Args:
        df_column_map (DataFrame): DataFrame containing column mapping information.

    Returns:
        str: A SQL JOIN clause string or an empty string if no key columns are available.
    """
    # Return empty string if DataFrame is None or empty
    if not df_column_map or df_column_map.rdd.isEmpty():
        return ""

    try:
        # Select key columns for join conditions
        pkey_df = df_column_map.filter(func.col("tgt_pk_column_name").isNotNull()) \
            .select(func.col("src_column_alias"), func.col("tgt_column_name").alias("tgt_column"))

        cluster_df = df_column_map.filter(func.col("tgt_cluster_column_name").isNotNull()) \
            .select(func.col("src_column_alias"), func.col("tgt_cluster_column_name").alias("tgt_column"))

        # Union and remove duplicates
        combined_df = pkey_df.union(cluster_df).distinct()

        # Collect and build the join clause
        join_conditions = [f"tgt.{row['tgt_column']} = src.{row['src_column_alias']}" for row in combined_df.collect()]

        # Join conditions with AND
        return " AND ".join(join_conditions) if join_conditions else ""

    except Exception as e:
        # Log the error or handle as needed
        function_name = inspect.currentframe().f_code.co_name
        print(f"{function_name}: Error building join clause: {e}")
        return ""


def build_update_clause(df_tbl2sync: Row, df_column_map: DataFrame) -> str:
    """
    Builds an optimized SQL UPDATE clause combining audit columns and non-primary key columns.
    """
    # Return early if DataFrame is None or empty
    if not df_column_map or df_column_map.rdd.isEmpty():
        return ""

    try:
        # Parse audit columns (validate size if needed)
        audit_cols = json.loads(df_tbl2sync.audit_columns) if df_tbl2sync.audit_columns else []

        # Build audit columns update part
        audit_part = ", ".join(f"{col['tgt_column']} = {col['tgt_column_default']}" for col in audit_cols if
                               "update" in col.get("dml_action", "").lower())

        # Filter and select only necessary columns
        filtered_df = df_column_map.filter(
            func.col("tgt_pk_column_name").isNull() &
            func.col("tgt_column_name").isNotNull() &
            (func.col("src_column_alias").isNotNull() | func.col("src_column_expression").isNotNull())
        ).select("tgt_column_name", "src_column_alias")  # no orderBy for performance

        # Collect non-key columns (validate size if necessary)
        column_updates = [f"{row['tgt_column_name']} = src.{row['src_column_alias']}" for row in filtered_df.collect()]

        # Combine audit and column updates
        update_parts = [audit_part] if audit_part else []
        if column_updates:
            update_parts.append(", ".join(column_updates))

        # Join parts and return
        return ", ".join(update_parts).strip()
    except Exception as e:
        # Log or handle the error as needed
        function_name = inspect.currentframe().f_code.co_name
        print(f"{function_name}: Error building update clause: {e}")
        return ""


def build_merge_clause(df_tbl2sync: Row, df_column_map: DataFrame) -> str:
    """
    Builds a dynamic SQL MERGE clause using the provided cached column mappings.

    Args:
        df_tbl2sync (Row): Row containing metadata for the target table.
        df_column_map (DataFrame): Cached DataFrame mapping source and target columns.

    Returns:
        str: A SQL MERGE statement.
    """
    # Efficient check for empty cached DataFrame
    if not (df_column_map and not df_column_map.rdd.isEmpty()):
        return ""  # Return empty string if no column map is available

    try:
        # Use cached df_column_map to build all clauses
        stg_columns_all = get_stg_tbl_all_cols(df_column_map)
        tgt_columns_all = get_tbl_all_cols(df_column_map, prefix="tgt")
        join_clause = build_join_clause(df_column_map)
        update_clause = build_update_clause(df_tbl2sync, df_column_map)
        values_list = get_tbl_all_cols(df_column_map, prefix="src")

        # Optional: Hash expressions for change detection
        # src_hash_expr = build_hash_expression(df_column_map, "src")
        # tgt_hash_expr = build_hash_expression(df_column_map, "tgt")

        # Build the MERGE SQL
        merge_sql = (
            f"MERGE INTO {df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table} AS tgt \n"
            f"USING (SELECT {stg_columns_all} FROM {df_tbl2sync.target_table}_data_sync) AS src \n"
            f"ON ({join_clause}) \n"
            f"WHEN MATCHED \n"
            # Uncomment for hash-based change detection
            # f"AND sha2(concat({src_hash_expr}), 512) != sha2(concat({tgt_hash_expr}), 512) \n"
            f"THEN UPDATE SET {update_clause} \n"
            f"WHEN NOT MATCHED THEN \n"
            f"INSERT ({tgt_columns_all.replace('tgt.', '')}) \n"
            f"VALUES ({values_list.replace('src.', '')})"
        )

        return merge_sql
    except Exception as e:
        # Log or handle the error as needed
        function_name = inspect.currentframe().f_code.co_name
        print(f"{function_name}: Error building MERGE clause: {e}")
        return ""


def get_delta_table_timestamp(dif_spark: SparkSession, df_tbl2sync: Row, catalog_name, sync_rec: dict, lg: logging.Logger) -> bool:
    """
    Retrieves and adjusts delta table timestamps for data synchronization.

    Args:
        dif_spark (SparkSession): Active Spark session.
        df_tbl2sync (Row): Row object containing table synchronization metadata.
        catalog_name (str): Catalog name for reference.
        sync_rec (dict): Dictionary to store timestamps and load type.
        lg (logging.Logger): Logger for logging errors and information.

    Returns:
        bool: True if successful, False otherwise.
    """
    try:
        # If no timestamp expression and query, it's a wipeNload
        if df_tbl2sync.timestamp_expression is None and df_tbl2sync.timestamp_query is None:
            sync_rec['load_type'] = 'wipeNload'
            return True

        # Default to append load type
        sync_rec['load_type'] = 'append'

        # Read existing timestamp values
        if not read_timestamp_value(dif_spark, df_tbl2sync, catalog_name, sync_rec, lg):
            lg.error(
                f"Failed to read timestamp values for table {df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}")
            return False

        # Process timestamps and apply adjustments if needed
        for column_name in ["target_timestamp1", "target_timestamp2"]:
            data_column = sync_rec.get(column_name)
            if data_column is not None:
                timestamp = data_column
                # Apply timestamp adjustment if specified
                if df_tbl2sync.timestamp_adjustment_minutes:
                    # Handle date-only format (YYYYMMDD)
                    if re.match(r'^\d{8}$', data_column):
                        timestamp += '000000'  # Append zeros for time component

                    # Adjust the timestamp
                    adjusted_dt = datetime.strptime(timestamp, "%Y%m%d%H%M%S") - timedelta(
                        minutes=abs(df_tbl2sync.timestamp_adjustment_minutes))
                    adjusted_timestamp = adjusted_dt.strftime("%Y%m%d%H%M%S")

                    # If original was date-only, truncate back
                    if re.match(r'^\d{8}$', data_column):
                        adjusted_data_column = adjusted_timestamp[:8]
                    else:
                        adjusted_data_column = adjusted_timestamp
                else:
                    adjusted_data_column = timestamp
            else:
                # No timestamp available
                timestamp = None
                adjusted_data_column = None

            # Update data dictionary
            sync_rec[column_name] = timestamp
            sync_rec["adjusted_" + column_name] = adjusted_data_column
        return True
    except Exception as e:
        lg.error(f"Error in get_delta_table_timestamp: {e}")
        return False


def create_cluster_partition_on_table(dif_spark: SparkSession, df_tbl2sync: Row, lg: logging.Logger) -> bool:
    """
    Creates liquid cluster or partition on a target table based on provided expressions.

    Args:
        dif_spark (SparkSession): Active Spark session.
        df_tbl2sync (Row): Row object containing table synchronization metadata.
        lg (logging.Logger): Logger for logging errors and information.

    Returns:
        bool: True if successful, False otherwise.
    """
    table_name = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
    liquid_cluster_expression = (df_tbl2sync.liquid_cluster_expression or "").strip()
    partition_expression = (df_tbl2sync.partition_expression or "").strip()
    cluster_partition_sql = ""

    try:
        # Apply liquid cluster if defined or "_AUTO_". "null" enables partitioning, if desired.
        if liquid_cluster_expression:
            cluster_partition_sql = f"ALTER TABLE {table_name} CLUSTER BY " + ( "AUTO" if liquid_cluster_expression == "_AUTO_" else f"({liquid_cluster_expression})" )

        if partition_expression:
            cluster_partition_sql = f"ALTER TABLE {table_name} PARTITIONED BY ({partition_expression})"

        if cluster_partition_sql:
            dif_spark.sql(cluster_partition_sql)

        return True
    except Exception as err_text:
        lg.error(f"Error applying partitioning or clustering on {table_name}: {err_text}")
        return False


def build_where_clause(df_tbl2sync: Row, sync_rec: dict) -> str:
    """
    Builds a dynamic WHERE clause for SQL queries based on filter and timestamp expressions.

    Args:
        df_tbl2sync (Row): Row containing filter and timestamp expressions.
        sync_rec (dict): Dictionary containing timestamp values and load type.

    Returns:
        str: A dynamically built WHERE clause.
    """
    # Start with a default WHERE clause
    where_clause = "WHERE 1=1"

    # Extract expressions
    filter_expression = df_tbl2sync.filter_expression
    timestamp_expression = df_tbl2sync.timestamp_expression

    # Tokens for timestamp replacement
    tokens = {
        '{_tstmp_token1_}': sync_rec.get("adjusted_target_timestamp1"),
        '{_tstmp_token2_}': sync_rec.get("adjusted_target_timestamp2")
    }

    # Append filter expression if available
    if filter_expression:
        where_clause += f" and {filter_expression}"

    # Handle timestamp expression for merge load types
    if timestamp_expression and any(value is not None for value in tokens.values()):
        # Replace tokens with actual timestamp values
        for token, value in tokens.items():
            if token in timestamp_expression and value is not None:
                timestamp_expression = timestamp_expression.replace(token, str(value))

        # Append timestamp expression if it's still valid
        if timestamp_expression:
            where_clause += f" AND {timestamp_expression}"
    return where_clause


def get_source_system_timestamps(dif_spark: SparkSession, jdbc_options: dict, df_tbl2sync: Row, sync_rec: dict,
                                 lg: logging.Logger) -> bool:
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
    try:
        # Prepare the timestamp query
        timestamp_query = df_tbl2sync.timestamp_query.strip()

        # Append source table if the query ends with 'from'
        if timestamp_query.lower().endswith(" from"):
            timestamp_query += f' {df_tbl2sync.source_schema}."{df_tbl2sync.source_table}"'

        # Execute the query
        df_source = dif_spark.read.format("jdbc").options(**jdbc_options).option("query", timestamp_query).load()

        # Efficiently get the first row (avoid multiple collects)
        first_row = df_source.first()

        if first_row:
            sync_rec['source_timestamp1'] = str(first_row[0]) if first_row[0] is not None else None
            sync_rec['source_timestamp2'] = str(first_row[1]) if first_row[1] is not None else None
        else:
            sync_rec['source_timestamp1'] = None
            sync_rec['source_timestamp2'] = None
        return True
    except Exception as err_text:
        lg.error(f"Error fetching source system timestamps: {err_text}")
        return False


def get_operation_metrics_on_delta_table(dif_spark: SparkSession, delta_table_name: str, metric_filter: Optional[str] = None) -> dict:
    """
    Retrieves the latest operation metrics from a Delta table based on load type.

    Args:
        dif_spark (SparkSession): Active Spark session.
        delta_table_name (str): Name of the Delta table.
        metric_filter (str): Optional filter.

    Returns:
        dict: Dictionary containing the operation metrics of the latest relevant operation.
    """
    if not metric_filter:
        operation_filter = "operation IN ('WRITE', 'CREATE TABLE AS SELECT', 'DELETE', 'MERGE')"
    else:
        operation_filter = f"operation in ('{metric_filter}')"

    # Load Delta Table
    delta_table = DeltaTable.forName(dif_spark, delta_table_name)

    # Determine the relevant operations to filter
##    if sync_rec['load_type'] in ('merge-full', 'merge-incremental'):
##        operation_filter = "operation = 'MERGE'"
##    else:

    # Retrieve the latest operation matching the filter
    last_operation = (delta_table.history().filter(operation_filter).orderBy("version", ascending=False).select(
        "operationMetrics").first())
    # Handle case where no matching operation is found
    if last_operation is None:
        return {}
    return last_operation["operationMetrics"]


def check_and_create_target_table(dif_spark: SparkSession, jdbc_options: dict, df_tbl2sync: Row, catalog_name: str, df_src: DataFrame, sync_rec: dict, lg: logging.Logger) -> tuple[bool, str]:

    is_table_created = 'N'
    ret = if_target_table_exists(dif_spark, df_tbl2sync, lg)
    if ret == -1:  ## error occurred when checking existence of target table
        return False, is_table_created
    if ret == 0:  ## table does not exist
        if not create_target_table(dif_spark, jdbc_options, df_tbl2sync, df_src, lg):
            return False, is_table_created
        is_table_created = 'Y'
        ## create an empty timestamp record for target table
        if df_tbl2sync.timestamp_expression or df_tbl2sync.timestamp_query:
            if not write_timestamp_value(dif_spark, df_tbl2sync, catalog_name, sync_rec, lg):
                return False, is_table_created
    ret = if_target_table_pkey_exists(dif_spark, df_tbl2sync, lg)
    if ret == -1:  ## error occurred when checking existence of primary key on target table
        return False, is_table_created
    if ret == 0:  ## pkey does not exist
        if not create_target_table_pkey(dif_spark, df_tbl2sync, df_src, lg):
            return False, is_table_created

    return True, is_table_created


def load_data_from_source_system(dif_spark: SparkSession, jdbc_options: dict, df_tbl2sync: Row, catalog_name: str,
                                  sync_rec: dict, lg: logging.Logger) -> bool:
    offset_value = 0
    write_end_time = None
    _tstmp_token1_ = None
    _tstmp_token2_ = None
    # is_table_created = 'N'
    delta_table_name = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"

    df_src = load_source_table_columns(dif_spark, jdbc_options, df_tbl2sync)
    if not df_src:
        return False
    df_src = df_src.cache()

    # ret = if_target_table_exists(dif_spark, df_tbl2sync, lg)
    # if ret == -1:  ## error occurred when checking existence of target table
    #     return False
    # if ret == 0:  ## table does not exist
    #     if not create_target_table(dif_spark, jdbc_options, df_tbl2sync, df_src, lg):
    #         return False
    #     is_table_created = 'Y'
    #     ## create an empty timestamp record for target table
    #     if df_tbl2sync.timestamp_expression or df_tbl2sync.timestamp_query:
    #         if not write_timestamp_value(dif_spark, df_tbl2sync, catalog_name, sync_rec, lg):
    #             return False
    # ret = if_target_table_pkey_exists(dif_spark, df_tbl2sync, lg)
    # if ret == -1:  ## error occurred when checking existence of primary key on target table
    #     return False
    # if ret == 0:  ## pkey does not exist
    #     if not create_target_table_pkey(dif_spark, df_tbl2sync, df_src, lg):
    #         return False

    ret, is_table_created = check_and_create_target_table(dif_spark, jdbc_options, df_tbl2sync, catalog_name, df_src, sync_rec, lg)
    if not ret:
        return False

    # Load target table columns
    df_tgt = load_target_table_columns(dif_spark, df_tbl2sync, lg)
    if df_tgt is None:
        return False  # Return None if the target table does not exist
    df_tgt = df_tgt.cache()

    df_column_map = build_column_map(df_tbl2sync, df_src, df_tgt, lg)
    if not df_column_map or df_column_map.rdd.isEmpty():
        return False

    df_src.unpersist()
    df_tgt.unpersist()

    pk_key_columns = get_tgt_tbl_pkey_cols(df_column_map).replace("tgt.", "src.")
    if not get_delta_table_timestamp(dif_spark, df_tbl2sync, catalog_name, sync_rec, lg):
        return False
    select_column_list = build_select_list(df_column_map)
    dup_join_clause = build_join_clause(df_column_map)
    #    merge_sql = build_merge_clause(df_tbl2sync, df_column_map)

    ## override load_type if specified
    sync_rec['load_type'] = df_tbl2sync.load_type if df_tbl2sync.load_type == 'wipeNload' else sync_rec['load_type']

    where_clause = build_where_clause(df_tbl2sync, sync_rec)
    sync_rec['filter_expression'] = where_clause

    if len(pk_key_columns) != 0:
        order_by_clause = f"order by {pk_key_columns}"
    else:
        order_by_clause = ""

    ## truncate target table to wipe and load data
    if sync_rec['load_type'] == 'wipeNload':
        try:
            dif_spark.sql(f"truncate table {delta_table_name}")
        except Exception as err_text:
            lg.error(f"{err_text}")
            return False

    ## get current timestamps from source system
    if df_tbl2sync.timestamp_query:
        if not get_source_system_timestamps(dif_spark, jdbc_options, df_tbl2sync, sync_rec, lg):
            return False

    ## start read loop
    read_count = df_tbl2sync.batch_size
    while read_count == df_tbl2sync.batch_size:
        try:

            limit_clause = f'limit {df_tbl2sync.batch_size} offset {offset_value} '
            read_query = f'select {select_column_list} from {df_tbl2sync.source_schema}."{df_tbl2sync.source_table}" as src ' + \
                         f'{where_clause} ' + \
                         f'{order_by_clause} ' + \
                         f'{limit_clause}'
            #            print(f"LOAD TYPE: {sync_rec['load_type']}, READ QUERY: {read_query}")
            read_start_time = datetime.now().isoformat()
            if sync_rec['sync_start_time'] is None:
                sync_rec['sync_start_time'] = read_start_time
            df_source = dif_spark.read.format("jdbc").options(**jdbc_options).option("query", read_query).load()
        except Exception as err_text:
            lg.error(f"{err_text}")
            return False

        ## start data load
        if read_count > 0:
            try:
                ## use the append construct
                if sync_rec['load_type'] in ('wipeNload', 'append'):
                    ## when paritioned
                    if df_tbl2sync.partition_expression:
                        df_source.write.format("delta").mode("append").partitionBy(
                            f"{df_tbl2sync.partition_expression}").option("mergeSchema", "true").saveAsTable(delta_table_name)
                    else:
                        df_source.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(delta_table_name)

                operation_metrics = get_operation_metrics_on_delta_table(dif_spark, delta_table_name)
                write_end_time = datetime.now().isoformat()

                ## get insert count
                if sync_rec['load_type'] in ('wipeNload', 'append'):
                    inserted_count = int(operation_metrics["numOutputRows"])
                    read_count = inserted_count  ## introduced on 2/25/2025
                    sync_rec['records_read'] += read_count
                    sync_rec['records_inserted'] += inserted_count

                batch_duration_in_minutes = round((datetime.fromisoformat(write_end_time) - datetime.fromisoformat(read_start_time)).total_seconds() / 60, 2)

                log_record = f"\nSource Object Name: {sync_rec['source_object_name']}\nTarget Object Name: {sync_rec['target_object_name']}\nLoad Type: {sync_rec['load_type']}\nTimestamp Adjustment in Minutes: {df_tbl2sync.timestamp_adjustment_minutes}\nFilter Expression: {sync_rec['filter_expression']}\nDeltaTable Timestamp1: {sync_rec['target_timestamp1']}\nAdjusted DeltaTable Timestamp1: {sync_rec['adjusted_target_timestamp1']}\nDeltaTable Timestamp2: {sync_rec['target_timestamp2']}\nAdjusted DeltaTable Timestamp2: {sync_rec['adjusted_target_timestamp2']}\nBatch Size: {df_tbl2sync.batch_size}\nOffset Value: {offset_value}\nRead Start: {read_start_time}\nWrite End: {write_end_time}\nDuration in Minutes: {batch_duration_in_minutes}\nRecords Read: {read_count}\nOperation Metrics: " + json.dumps(operation_metrics, indent=4, sort_keys=True)
                lg.info(log_record)
                offset_value += read_count

            except Exception as err_text:
                lg.error(f"{err_text}")
                return False

    sync_rec['sync_end_time'] = datetime.now().isoformat() if write_end_time is None else write_end_time
    sync_rec['sync_time_in_minutes'] = round((datetime.fromisoformat(sync_rec['sync_end_time']) - datetime.fromisoformat(sync_rec['sync_start_time'])).total_seconds() / 60, 2)
    sync_summary = "Sync Summary: " + json.dumps(sync_rec, indent=4, sort_keys=True)
    lg.info(sync_summary)

    ## commit source system timestamps to Timestamps table
    if df_tbl2sync.timestamp_expression is not None or df_tbl2sync.timestamp_query is not None:
        if not write_timestamp_value(dif_spark, df_tbl2sync, catalog_name, sync_rec, lg):
            return False

    ## create the cluster or partition are the initial load (base load)
    if is_table_created == 'Y' and df_tbl2sync.partition_expression:            ## or df_tbl2sync.liquid_cluster_expression):
        create_cluster_partition_on_table(dif_spark, df_tbl2sync, lg)

    if not remediate_duplicates(dif_spark, df_tbl2sync, dup_join_clause, pk_key_columns, lg):
        return False

    ## clear from cache
    df_column_map.unpersist()

    ## run post sync sql if any
    try:
        if df_tbl2sync.post_sync_sql:
            start_datetime = datetime.now().isoformat()
            dif_spark.sql(df_tbl2sync.post_sync_sql)
            operation_metrics = get_operation_metrics_on_delta_table(dif_spark, delta_table_name)
            if operation_metrics:
                post_sync_sql_metrics = operation_metrics.copy()
                post_sync_sql_metrics["target_object_name"] = delta_table_name  ## to help parse the log
                post_sync_sql_metrics_str = json.dumps(post_sync_sql_metrics, indent=4, sort_keys=True)
                lg.info(f"Post-sync SQL for {delta_table_name} completed: post_sync_sql_time_in_minutes {round((datetime.now() - datetime.fromisoformat(start_datetime)).total_seconds() / 60, 2)}")
                lg.info(f"Post-sync SQL Metrics: {post_sync_sql_metrics_str}")
    except Exception as err_text:
        lg.error(f"Post Sync SQL: {err_text}")
        return False

    return True


def init_sync_rec(df_tbl2sync: Row) -> dict[str, Any]:
    """
    Initializes a data dictionary for the synchronization process.

    Args:
        df_tbl2sync (Row): Row containing source and target table metadata.

    Returns:
        dict: A dictionary initialized with default values for synchronization.
    """
    try:
        # Build source and target object names
        source_object_name = f"{df_tbl2sync.source_system}.{df_tbl2sync.source_schema}.{df_tbl2sync.source_table}"
        target_object_name = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"

        # Initialize data dictionary
        sync_rec = {
            "source_object_name": source_object_name,
            "target_object_name": target_object_name,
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
            "sync_start_time": None,
            "sync_end_time": None,
            "sync_time_in_minutes": None
        }
        return sync_rec
    except AttributeError as e:
        # Handle missing attributes in df_tbl2sync
        print(f"Error initializing  sync_rec: {e}")
        return {"error": f"Failed to initialize  sync_rec: {e}"}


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


def validate_source_system_table_data(json_str: str, lg: logging.Logger):
    """
    Validates if the provided JSON string can be parsed.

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
    except json.JSONDecodeError as error_text:
        lg.error(f"JSONDecodeError parsing JSON: {error_text}")
        return error_text

    except TypeError as error_text:
        lg.error(f"TypeError encountered: {error_text}")
        return error_text
    return ""  # No errors found


def run_housekeeping_tasks(dif_spark, df_tbl2sync: Row, lg: logging.Logger) -> bool:
    """
    Executes housekeeping tasks (OPTIMIZE and VACUUM) on the specified table.

    Args:
        dif_spark (SparkSession): Active Spark session.
        df_tbl2sync (Row): Row containing table synchronization metadata.
        lg (logging.Logger): Logger for logging task status and errors.

    Returns:
        bool: True if tasks completed successfully, False otherwise.
    """

    delta_table_name = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
    liquid_cluster_expression = (df_tbl2sync.liquid_cluster_expression or "").strip()

    try:
        # Build query to check if the table exists
        check_table_query = f"""
            SELECT 'table_exists' AS table_exists
            FROM system.information_schema.tables
            WHERE table_catalog = '{df_tbl2sync.target_catalog}'
              AND table_schema = '{df_tbl2sync.target_schema}'
              AND table_name = '{df_tbl2sync.target_table}'
        """
        # Execute the query and get the optimization command
        df = dif_spark.sql(check_table_query)
        if df.first() is not None:
            optimize_query = f"""OPTIMIZE {delta_table_name} {'FULL' if (liquid_cluster_expression and liquid_cluster_expression.upper() != '_AUTO_') else ''}
"""

            # Run OPTIMIZE
            start_datetime = datetime.now().isoformat()
            dif_spark.sql(optimize_query)
            lg.info(f"OPTIMIZE for {delta_table_name} completed: optimize_time_in_minutes {round((datetime.now() - datetime.fromisoformat(start_datetime)).total_seconds() / 60, 2)}")

            # Prepare and run VACUUM
            vacuum_query = f"VACUUM {delta_table_name} RETAIN 24 HOURS"
            start_datetime = datetime.now().isoformat()
            dif_spark.sql(vacuum_query)
            lg.info(f"VACUUM for {delta_table_name} completed: vacuum_time_in_minutes {round((datetime.now() - datetime.fromisoformat(start_datetime)).total_seconds() / 60, 2)}")
        return True
    except Exception as err_text:
        lg.error(f"Error running housekeeping tasks: {err_text}")
        return False


def build_sql_join_for_columns(audit_column_specs: list, src_prefix: str, tgt_prefix: str):
    """
    Build a sql style join clause of column names from audit_column_specs.

    Parameters:
    - audit_column_specs (list): List of dictionaries, each containing a 'tgt_column' key.
    - src_prefix (str): prefix for source column names.
    - tgt_prefix (str): prefix for target column names.

    Returns:
    - str: sql style join clause
    """
    if not audit_column_specs:
        return ''

    src_prefix = src_prefix or 'src'
    tgt_prefix = tgt_prefix or 'tgt'

    return ' AND '.join(f"{src_prefix}.{col['tgt_column']} = {tgt_prefix}.{col['tgt_column']}" for col in audit_column_specs if 'tgt_column' in col)


def build_csv_list_for_columns(audit_column_specs: list, prefix: str):
    """
    Build an CSV list of column names from audit_column_specs.

    Parameters:
    - audit_column_specs (list): List of dictionaries, each containing a 'tgt_column' key.
    - prefix (str): prefix for column name.

    Returns:
    - str: comma separate string of column names.
    """
    if not audit_column_specs:
        return ''
    return ', '.join(f"{prefix + '.' if prefix else ''}{col['tgt_column']}" for col in audit_column_specs if 'tgt_column' in col)


def build_order_by(col_list: list, prefix: str, all_or_first: str, asc_desc_order: str) -> str:
    """
    Build an ORDER BY clause from a list of dictionaries with 'tgt_column' keys.

    Parameters:
    - col_list (list): List of dictionaries, each containing a 'tgt_column' key.
    - prefix (str): prefix for column name.
    - all_or_first (str): Either 'first' or 'all' to determine how many columns to use.
    - asc_desc_order (str): Sort direction, e.g., 'ASC' or 'DESC'.

    Returns:
    - str: ORDER BY clause string.
    """
    if not col_list:
        return ''

    col_prefix =  prefix + "." if prefix else ''
    if all_or_first == "first":
        return f"{col_prefix}{col_list[0]['tgt_column']} {asc_desc_order}"
    elif all_or_first == "all":
        return f', {col_prefix}'.join(f"{item['tgt_column']} {asc_desc_order}" for item in col_list)
    else:
        return ''


def remediate_duplicates(dif_spark: SparkSession, df_tbl2sync: Row, dup_join_clause: str, pk_key_columns: str,
                         lg) -> bool:
    """
    Remediates duplicate records in a Delta table based on primary key columns and timestamps.

    Args:
        dif_spark (SparkSession): Active Spark session.
        df_tbl2sync (Row): Row containing table synchronization metadata.
        dup_join_clause (str): Join clause to identify duplicates.
        pk_key_columns (str): Primary key columns to partition by.
        lg (logging.Logger): Logger for logging task status and errors.

    Returns:
        bool: True if deduplication was successful, False otherwise.
    """
    try:
        audit_cols = json.loads(df_tbl2sync.audit_columns) if df_tbl2sync.audit_columns else []
        audit_columns_sql_join = build_sql_join_for_columns(audit_cols, "src", "tgt")
        audit_columns_csv_list = build_csv_list_for_columns(audit_cols, "tgt")
        order_by_list = build_order_by(audit_cols, "tgt", "first", "DESC")
        # Prepare join and key clauses
        join_clause = dup_join_clause.replace("src.", "dup.")
        key_columns = pk_key_columns.replace("src.", "tgt.")
        audit_column_join = audit_columns_sql_join.replace('src.', 'dup.')

        delta_table_name = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
        dup_table_name = f"{df_tbl2sync.target_table}_dupkeys"

        if not key_columns:
            lg.info("No primary key columns exist for table {table_name} for deduplication.")
            return True  # No keys to deduplicate on

        # Step 1: Create temporary view with duplicate rows
        dedup_query = f"""
            CREATE OR REPLACE TEMPORARY VIEW {dup_table_name} AS
            SELECT dups.*
            FROM (
                SELECT {key_columns}, {audit_columns_csv_list}, ROW_NUMBER() OVER (PARTITION BY {key_columns} ORDER BY {order_by_list}) AS rn
                FROM {delta_table_name} AS tgt
            ) AS dups
            WHERE dups.rn > 1
        """
        start_datetime = datetime.now().isoformat()
        lg.info(f"Deduplication for {delta_table_name} started.")
        dif_spark.sql(dedup_query)

        # Step 2: Count duplicates
        dup_count = dif_spark.sql(f"SELECT COUNT(*) FROM {dup_table_name}").first()[0]

        # Step 3: Delete duplicate records
        if dup_count > 0:
            delete_query = f"""
                DELETE FROM {delta_table_name} AS tgt
                WHERE EXISTS (
                    SELECT 1 FROM {dup_table_name} AS dup
                    WHERE {join_clause}""" + (f""" AND {audit_column_join}""" if len(audit_column_join) > 0 else "") + ")"
            dif_spark.sql(delete_query)

        # Step 4: Drop temporary view
        dif_spark.sql(f"DROP VIEW IF EXISTS {dup_table_name}")

        lg.info(f"Deduplication for {delta_table_name} completed: dedup_time_minutes {round((datetime.now() - datetime.fromisoformat(start_datetime)).total_seconds() / 60, 2)}")

        # Step 5: Log deduplication metrics
        metric_filter = 'DELETE'
        operation_metrics = get_operation_metrics_on_delta_table(dif_spark, delta_table_name, metric_filter)

        if operation_metrics:
            dedup_metrics = operation_metrics.copy()
            dedup_metrics["target_object_name"] = delta_table_name  ## to help parse the log
            dedup_metrics_str = json.dumps(dedup_metrics, indent=4, sort_keys=True)
            lg.info(f"Deduplication Metrics: {dedup_metrics_str}")
        else:
            lg.info(f"Nothing to dedup or no {metric_filter} operation found in Delta table history.")

        return True

    except Exception as err_text:
        lg.error(f"Error during deduplication: {err_text}")
        return False


def extract_sync_log_segments(log_path: str, log_regex_pattern: dict) -> list[str]:
    segments = []
    current = []
    in_block = False

    with open(log_path, "r", encoding="utf-8") as f:
        for line in f:
            if log_regex_pattern.get('sync_start') in line:
                in_block = True
                current = [line]
            elif log_regex_pattern.get('sync_end') in line and in_block:
                current.append(line)
                segments.append("".join(current))
                in_block = False
            elif in_block:
                current.append(line)

    return segments


def parse_sync_log_segment(segment: str, log_regex_pattern: dict) -> dict:
    row = {}
    # Table name
    table_match = re.search(rf"{re.escape(log_regex_pattern.get('sync_start'))} ([\w\.]+)", segment)
    table = table_match.group(1) if table_match else None
    row["Target Table"] = table

    # Sync Summary
    sync_match = log_regex_pattern.get('sync_summary_re').search(segment)
    if sync_match:
        try:
            sync = json.loads(sync_match.group(1))
            row.update({
                "Load Type": sync.get("load_type"),
                "Records Read": sync.get("records_read"),
                "Records Inserted": sync.get("records_inserted"),
                "Records Updated": sync.get("records_updated"),
                "Records Deleted": sync.get("records_deleted"),
                "Sync Time (min)": sync.get("sync_time_in_minutes"),
                "Error": sync.get("error"),
            })
        except json.JSONDecodeError:
            pass

    # Deduplication Metrics
    dedup_match = log_regex_pattern.get('dedup_metrics_re').search(segment)
    if dedup_match:
        try:
            dedup = json.loads(dedup_match.group(1))
            row["Deduplicated Rows"] = dedup.get("numDeletedRows")
        except json.JSONDecodeError:
            pass

    # Times
    if dup_match := log_regex_pattern.get('dedup_time_re').search(segment): row["Dedup Time (min)"] = float(dup_match.group(1))

    if opt_match := log_regex_pattern.get('optimize_time_re').search(segment):
        if opt_match.group(1) == table:
            row["Optimize Time (min)"] = float(opt_match.group(2))

    if vac_match := log_regex_pattern.get('vacuum_time_re').search(segment):
        if vac_match.group(1) == table:
            row["Vacuum Time (min)"] = float(vac_match.group(2))

    return row


def format_sync_log_metrics_df(df: pd.DataFrame) -> pd.DataFrame:
    number_cols = [
        "Records Read", "Records Inserted", "Records Updated",
        "Records Deleted", "Deduplicated Rows"
    ]
    time_cols = [
        "Sync Time (min)", "Dedup Time (min)",
        "Optimize Time (min)", "Vacuum Time (min)"
    ]

    for col in number_cols:
        if col in df.columns:
            df[col] = df[col].apply(lambda x: f"{int(x):,}" if pd.notnull(x) else "")

    for col in time_cols:
        if col in df.columns:
            df[col] = df[col].apply(lambda x: f"{x:.2f}" if pd.notnull(x) else "")

    return df


def parse_sync_log(log_path: str, format_output: bool = True) -> pd.DataFrame:
    # logfile regex patterns
    log_regex_pattern = {
    "sync_start": "Sync started for table:",
    "sync_end": "Sync completed for table:",
    "sync_summary_re": re.compile(r"Sync Summary:\s*({.*?})", re.DOTALL),
    "dedup_metrics_re": re.compile(r"Deduplication Metrics:\s*({.*?})", re.DOTALL),
    "dedup_time_re": re.compile(r"dedup_time_minutes (\d+\.\d+)"),
    "optimize_time_re": re.compile(r"OPTIMIZE for ([\w\.]+) completed: optimize_time_in_minutes (\d+\.\d+)"),
    "vacuum_time_re": re.compile(r"VACUUM for ([\w\.]+) completed: vacuum_time_in_minutes (\d+\.\d+)")
}

    log_segments = extract_sync_log_segments(log_path, log_regex_pattern)
    parsed_rows = [parse_sync_log_segment(log_seg, log_regex_pattern) for log_seg in log_segments]
    df = pd.DataFrame(parsed_rows)
    return format_sync_log_metrics_df(df) if format_output else df


def upload_logfile_to_s3(logfilename: str, s3bucket: str, s3filepath_name: str):
    """Uploads the log file to an S3 bucket."""
    try:
        s3_client = boto3.client("s3")
        s3_client.upload_file(logfilename, s3bucket, s3filepath_name)
        print(f"Log file uploaded to S3: s3://{s3bucket}/{s3filepath_name}")
    except Exception as e:
        print(f"Error uploading log to S3: {str(e)}")


def extract_columns_from_timestamp_expression(expressions):
    result_lines = []

    # Match valid column identifiers (quoted or unquoted)
    col_name_pattern = re.compile(r'"[^"]+"|\b[A-Z_][A-Z0-9_]*\b', re.IGNORECASE)

    # SQL keywords/types to exclude from column capture
    exclude_set = {
        "CAST", "AS", "OR", "AND", "NOT", "NULL", "IN", "IS", "LIKE", "BETWEEN",
        "TRUE", "FALSE", "BIGINT", "INT", "VARCHAR", "CHAR", "STRING", "FLOAT",
        "DATE", "TIMESTAMP"
    }

    for expr in expressions:
        seen = set()
        matches = []

        # For each {...}, look left and extract the closest valid column
        for match in re.finditer(r'\{.*?\}', expr):
            left_expr = expr[:match.start()]
            # Walk backwards from the current `{}` to find the closest column-like token
            for col_match in reversed(list(col_name_pattern.finditer(left_expr))):
                col = col_match.group(0).strip()
                if col.upper() not in exclude_set and col not in seen:
                    seen.add(col)
                    matches.append((col, col_match.start()))
                    break  # Only capture the closest one to the left of {}

        # Sort and keep in order of appearance
        matches.sort(key=lambda x: x[1])
        ordered_cols = [col for col, _ in matches]
        result_lines.append(", ".join(ordered_cols))

    return "\n".join(result_lines)


def sync_one_table(dif_spark: SparkSession, jdbc_options: dict, df_tbl2sync: Row, catalog_name: str,
                   lg: logging.Logger) -> bool:
    """
    Runs housekeeping and the source-to-raw load for one table.

    Returns:
        bool: True if the table synced, False if it was skipped or failed.
    """
    table_identifier = f"{df_tbl2sync.target_catalog}.{df_tbl2sync.target_schema}.{df_tbl2sync.target_table}"
    lg.info(f"Sync started for table: {table_identifier}")
    print(f"Sync started for table: {table_identifier}")

    sync_rec = init_sync_rec(df_tbl2sync)
    run_housekeeping_tasks(dif_spark, df_tbl2sync, lg)

    # Validate computed columns JSON if available
    if df_tbl2sync.computed_column and validate_source_system_table_data(df_tbl2sync.computed_column, lg):
        lg.error(f"Invalid computed column JSON for table: {table_identifier}")
        return False  # Skip this table and move to the next

    # Load data from source system
    if not load_data_from_source_system(dif_spark, jdbc_options, df_tbl2sync, catalog_name, sync_rec, lg):
        lg.error(f"Sync Error: Failed to sync data to target table: {table_identifier}")
        return False

    lg.info(f"Sync completed for table: {table_identifier}")
    return True


class _BufferHandler(logging.Handler):
    """Collects log records in memory so one table's log can be written as a block."""

    def __init__(self):
        super().__init__()
        self.records = []

    def emit(self, record):
        self.records.append(record)


# Serialises the flush of buffered per-table logs into the shared log file.
_log_flush_lock = threading.Lock()


def _sync_one_table_buffered(dif_spark: SparkSession, jdbc_options: dict, df_tbl2sync: Row, catalog_name: str,
                             lg: logging.Logger) -> bool:
    """
    Runs sync_one_table on a worker thread with its log records buffered.

    When the table finishes (or fails), its records are written to lg's handlers in one
    block. That keeps each table's 'Sync started' .. 'Sync completed' segment contiguous
    in the log file, which parse_sync_log relies on, even when tables run in parallel.
    Records keep their original timestamps, function names and line numbers.
    """
    buffer_handler = _BufferHandler()
    table_lg = logging.Logger(f"{lg.name}.{df_tbl2sync.target_table}", lg.level)
    table_lg.propagate = False
    table_lg.addHandler(buffer_handler)
    try:
        return sync_one_table(dif_spark, jdbc_options, df_tbl2sync, catalog_name, table_lg)
    finally:
        with _log_flush_lock:
            for record in buffer_handler.records:
                lg.handle(record)


def run_table_syncs(dif_spark: SparkSession, jdbc_options: dict, df_sync_collection: list[Row], catalog_name: str,
                    lg: logging.Logger, max_parallel_tables: int = 1) -> None:
    """
    Syncs every table in df_sync_collection.

    max_parallel_tables <= 1 keeps the original behaviour: one table at a time, logging
    straight to lg.

    max_parallel_tables > 1: tables are grouped by sync_order (the collection is already
    sorted by sync_order, target_table) and the groups run one after another, so ordering
    between groups is preserved. Within a group, up to max_parallel_tables tables load at
    once on the shared Spark session, each with its own JDBC connection to the source.
    A group that lists the same target table twice runs sequentially.

    An uncaught exception while syncing a table stops the sync, as in the sequential
    loop: tables still queued are not started, tables already running finish, and the
    exception is re-raised.
    """
    if max_parallel_tables <= 1:
        for df_tbl2sync in df_sync_collection:
            sync_one_table(dif_spark, jdbc_options, df_tbl2sync, catalog_name, lg)
        return

    for sync_order, group in groupby(df_sync_collection, key=lambda row: row.sync_order):
        group = list(group)
        targets = [row.target_table for row in group]
        workers = min(max_parallel_tables, len(group))
        if len(set(targets)) != len(targets):
            workers = 1
            lg.warning(f"Sync order {sync_order}: duplicate target tables, running sequentially")
        lg.info(f"Sync order {sync_order}: {len(group)} tables, {workers} in parallel")

        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="dif_sync") as pool:
            futures = [
                pool.submit(_sync_one_table_buffered, dif_spark, jdbc_options, df_tbl2sync, catalog_name, lg)
                for df_tbl2sync in group
            ]
            try:
                for future in as_completed(futures):
                    future.result()
            except Exception:
                # Do not start tables still queued in this group; running ones finish.
                for future in futures:
                    future.cancel()
                raise


def sync_sap_data_to_raw(dif_spark, catalog_name, source_type, source_system, data_sync_category, data_sync_frequency,
                         max_parallel_tables: int = 1):
    """
    Synchronizes SAP data to raw storage.

    Args:
        dif_spark (SparkSession): Active Spark session.
        catalog_name (str): Catalog name.
        source_type (str): Source type identifier.
        source_system (str): Source system identifier.
        data_sync_category (str): Data sync category.
        data_sync_frequency (str): Data sync frequency.
        max_parallel_tables (int): Tables to load at once within a sync_order group.
            1 (default) loads one table at a time, as before.

    Returns:
        bool: True if synchronization was successful, False otherwise.
    """
    # Prepare scope and logging
    lg = None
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

        # Validate JSON fields (audit_columns, special_character_substitution)
        for field_name in ['audit_columns', 'special_character_substitution']:
            json_data = getattr(df_tbl2sync, field_name, None)
            if json_data and validate_source_system_table_data(json_data, lg) != "":
                lg.error(f"Invalid JSON in field: {field_name}")
                return False

        lg.info(f"Data sync started for SourceType: {source_type}, SourceSystem: {source_system}, Category: {data_sync_category}, Frequency: {data_sync_frequency}, MaxParallelTables: {max_parallel_tables}")

        # Process each table in the sync collection
        run_table_syncs(dif_spark, jdbc_options, df_sync_collection, catalog_name, lg, max_parallel_tables)

        lg.info(f"Data sync completed for SourceType: {source_type}, SourceSystem: {source_system}, Category: {data_sync_category}, Frequency: {data_sync_frequency}")

        return True

    except Exception as e:
        function_name = inspect.currentframe().f_code.co_name
        error_message = f"{function_name}: Error during sync process: {e}"
        print(error_message)
        return False

    finally:
        # Ensure log file is closed and uploaded to S3
        if file_handler:
            file_handler.close()
            lg.removeHandler(file_handler)
            if s3bucket_log_path:
                upload_logfile_to_s3(file_handler.baseFilename, s3bucket_log_path, s3logfilename)
        df = parse_sync_log(file_handler.baseFilename)
        print(df.to_csv(sep=';', index=False))


## main starts here
# g_dif_spark = SparkSession.builder.getOrCreate()
# # Disable the retention duration check
# g_dif_spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
# # enable columnar data transfers between PySpark and Pandas
# g_dif_spark.conf.set(key="spark.sql.execution.arrow.pyspark.enabled", value="true")
#
# g_catalog_name = 'prod_data_ingestion_framework'
# g_source_type = 'saphana'
# g_source_system = 's4p'
# g_data_sync_category = 'Prod Workload'
# g_data_sync_frequency = '%'

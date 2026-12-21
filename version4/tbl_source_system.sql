CREATE TABLE bi_test.db_jobctl.source_system (
  source_type STRING COLLATE UTF8_BINARY COMMENT 'Label identifying the type of source system e.g., sql, oracle, saphana, datasphere',
  source_system STRING COLLATE UTF8_BINARY COMMENT 'Label identifying the data source e.g., enertia, s4p, freestone-procount',
  target_catalog STRING COLLATE UTF8_BINARY,
  target_schema STRING COLLATE UTF8_BINARY,
  audit_columns STRING COLLATE UTF8_BINARY COMMENT 'Columns defined in json format that will be appended to the target_table e.g., This adds 2 columns to each databricks table which store the creation and recent modification timestamp values. [{"dml_action": "insert", "tgt_column": "zdtim_created_utc", "tgt_column_type": "timestamp", "tgt_column_nullability": "not null", "tgt_column_default": "current_timestamp()", "tgt_column_comment": "record created timestamp (UTC)"}, {"dml_action": "insert,update", "tgt_column": "zdtim_updated_utc", "tgt_column_type": "timestamp", "tgt_column_nullability": "not null", "tgt_column_default": "current_timestamp()", "tgt_column_comment": "record modified timestamp (UTC)"}]',
  source_table_metadata_query STRING COLLATE UTF8_BINARY,
  source_table_comment_query STRING COLLATE UTF8_BINARY,
  source_table_column_comment_query STRING COLLATE UTF8_BINARY,
  target_table_metadata_query STRING COLLATE UTF8_BINARY,
  target_table_exists_query STRING COLLATE UTF8_BINARY,
  target_table_pkey_exists_query STRING COLLATE UTF8_BINARY,
  dif_timestamps_catalog_schema STRING COLLATE UTF8_BINARY,
  dif_logs_table_name STRING COLLATE UTF8_BINARY COMMENT 'Run log table, three-part name catalog.schema.table (letters, digits and _ only), created from tbl_dif_sync_log.sql. One record per table and per run. NULL: the run is not logged to a table.')
USING delta
TBLPROPERTIES (
  'delta.checkpoint.writeStatsAsJson' = 'false',
  'delta.checkpoint.writeStatsAsStruct' = 'true',
  'delta.columnMapping.mode' = 'name',
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')

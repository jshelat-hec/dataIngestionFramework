CREATE TABLE prod_data_ingestion_framework.config.source_system (
  source_type STRING NOT NULL COMMENT 'Label identifying the type of source system e.g., sql, oracle, saphana, datasphere',
  source_system STRING NOT NULL COMMENT 'Label identifying the data source e.g., enertia, s4p, freestone-procount',
  target_catalog STRING NOT NULL COMMENT 'Name of databricks catalog where objects from source system will be saved',
  target_schema STRING NOT NULL COMMENT 'Name of databricks schema where objects from source_system will be saved',
  audit_columns STRING COMMENT 'JSON array of audit columns appended to each target table (e.g., zdtim_created_utc, zdtim_updated_utc)',
  special_character_substitution STRING COMMENT 'JSON find/replace map for unsupported characters in table/column names, e.g. [{"find": "/", "replace": "_"}]',
  s3bucket_log_path STRING COMMENT 's3 bucket path where log files will be saved',
  CONSTRAINT source_system_pk PRIMARY KEY (source_system)
)
USING DELTA
COMMENT 'This table contains information about data sources from where data in ingested into Databricks.'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.enableRowTracking' = 'true',
  'delta.enableInCommitTimestamps' = 'true'
);
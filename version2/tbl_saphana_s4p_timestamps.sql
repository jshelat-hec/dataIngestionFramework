CREATE TABLE prod_data_ingestion_framework.sync_ts.saphana_s4p_timestamps (
  target_catalog STRING COLLATE UTF8_BINARY,
  target_schema STRING COLLATE UTF8_BINARY,
  target_table STRING COLLATE UTF8_BINARY,
  timestamp1 STRING COLLATE UTF8_BINARY,
  timestamp2 STRING COLLATE UTF8_BINARY,
  zdtim_created_utc TIMESTAMP NOT NULL DEFAULT current_timestamp(),
  zdtim_updated_utc TIMESTAMP NOT NULL DEFAULT current_timestamp())
USING delta
TBLPROPERTIES (
  'delta.checkpointPolicy' = 'v2',
  'delta.enableDeletionVectors' = 'true',
  'delta.enableInCommitTimestamps' = 'true',
  'delta.enableRowTracking' = 'true',
  'delta.feature.allowColumnDefaults' = 'supported',
  'delta.feature.catalogManaged' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.domainMetadata' = 'supported',
  'delta.feature.inCommitTimestamp' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.rowTracking' = 'supported',
  'delta.feature.v2Checkpoint' = 'supported',
  'delta.feature.vacuumProtocolCheck' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
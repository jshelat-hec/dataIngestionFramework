CREATE TABLE bi_test.db_jobctl.saphana_s4p_timestamps (
  target_catalog STRING COLLATE UTF8_BINARY,
  target_schema STRING COLLATE UTF8_BINARY,
  target_table STRING COLLATE UTF8_BINARY,
  timestamp1 STRING COLLATE UTF8_BINARY,
  timestamp2 STRING COLLATE UTF8_BINARY,
  zdtim_created_utc TIMESTAMP NOT NULL DEFAULT current_timestamp(),
  zdtim_updated_utc TIMESTAMP NOT NULL DEFAULT current_timestamp())
USING delta
TBLPROPERTIES (
  'delta.checkpoint.writeStatsAsJson' = 'false',
  'delta.checkpoint.writeStatsAsStruct' = 'true',
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.allowColumnDefaults' = 'supported',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
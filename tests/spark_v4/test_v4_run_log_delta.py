"""
Version 4 run log table on real local Spark and Delta: the DDL in version4/tbl_dif_sync_log.sql creates a table
that write_log_records can append table and run records to (types, nested log_messages, UTC timestamps), and
delete_old_log_records removes only old records of the same run parameters.
Run: uv run --no-project --with "pyspark>=4.0,<4.1" --with "delta-spark>=4.0,<4.1" --with pytest --with pandas pytest tests/spark_v4 -q
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import dataIngestionFramework as dif

DDL = (Path(__file__).resolve().parent.parent.parent / "version4" / "tbl_dif_sync_log.sql").read_text(encoding="utf-8")
TABLE = "dif_sync_log_test"
RUN_INFO = {"run_id": "r1", "source_type": "saphana", "source_system": "s4p", "run_data_sync_category": "MISC",
            "run_data_sync_frequency": "IntraDaily", "dif_config_catalog_schema": "bi_test.db_jobctl",
            "job_id": 917766495335624, "job_run_id": 463045639071341, "task_run_id": 172093064942667, "run_by": "u@x"}


def _create(spark):
    # Local Delta has no Unity Catalog: drop the three-part name and CLUSTER BY AUTO (automatic clustering
    # needs Databricks predictive optimization); the columns are the DDL's own.
    ddl = DDL.replace("bi_test.db_jobctl.dif_sync_log", TABLE).replace("CLUSTER BY AUTO\n", "")
    ddl = "\n".join(l for l in ddl.split("\n") if not l.startswith("--"))
    spark.sql(f"DROP TABLE IF EXISTS {TABLE}")
    spark.sql(ddl)


def _table_record():
    cfg = SimpleNamespace(source_system="s4p", source_schema="SAPHANADB", source_table="ACDOCA", target_catalog="bi_test",
                          target_schema="db_jobctl", target_table="acdoca", sync_order=100, data_sync_category="ACCT",
                          data_sync_frequency="IntraDaily", timestamp_adjustment_minutes=1, liquid_cluster_expression=None)
    sync_rec = dif.init_sync_rec(cfg)
    start = datetime(2026, 12, 21, 18, 19, 35, tzinfo=timezone.utc)
    sync_rec.update(load_type="append", filter_expression="WHERE 1=1 AND (TIMESTAMP >= 20261221180632)",
                    target_timestamp1="20261221180732", source_timestamp1="20261221182002", records_read=9889,
                    records_inserted=9889, src_table_record_count=2708772088, tgt_table_record_count=777852,
                    sync_start_time=(start + timedelta(seconds=40)).isoformat(),
                    sync_end_time=(start + timedelta(seconds=51)).isoformat(), sync_time_in_minutes=0.18,
                    dedup_rows_deleted=112, dedup_time_in_minutes=0.11, optimize_full=False,
                    optimize_time_in_minutes=0.26, vacuum_time_in_minutes=0, batch_size=1000000, batches=1,
                    sync_status="completed", table_start_utc=start, table_end_utc=start + timedelta(minutes=2),
                    table_time_in_minutes=2.0, clustering_after="AUTO", warnings=["w1"])
    msgs = [{"logged_at_utc": start, "level": "INFO", "function": "sync_sap_data_to_raw", "line": 10,
             "message": "Sync started for table: bi_test.db_jobctl.acdoca"}]
    return dif.build_table_record(cfg, sync_rec, RUN_INFO, msgs)


def test_v4_records_append_to_a_table_created_from_the_ddl(delta_spark):
    spark = delta_spark
    _create(spark)
    try:
        start = datetime(2026, 12, 21, 18, 19, 35, tzinfo=timezone.utc)
        run = dif.build_run_record(RUN_INFO, "completed", start, start + timedelta(minutes=2, seconds=22), 1, [], None,
                                   [], [])
        assert dif.write_log_records(spark, TABLE, [_table_record(), run]) is True
        rows = {r.record_type: r for r in spark.table(TABLE).collect()}
        t, r = rows["table"], rows["run"]
        assert (t.target_table, t.sync_status, t.records_inserted, t.dedup_rows_deleted, t.tgt_table_record_count,
                t.vacuum_time_in_minutes, t.warnings, t.clustering_after) == \
            ("acdoca", "completed", 9889, 112, 777852, 0.0, ["w1"], "AUTO")
        assert (t.job_run_id, t.table_data_sync_category, t.run_data_sync_category) == (463045639071341, "ACCT", "MISC")
        assert t.log_messages[0].message == "Sync started for table: bi_test.db_jobctl.acdoca"
        assert t.log_messages[0].line == 10
        # UTC instants survive whatever the session time zone is
        utc = spark.sql(f"SELECT date_format(to_utc_timestamp(table_start_utc, current_timezone()), "
                        f"'yyyy-MM-dd HH:mm:ss') FROM {TABLE} WHERE record_type = 'table'").first()[0]
        assert utc == "2026-12-21 18:19:35"
        assert (r.run_status, r.tables_total, r.tables_failed, r.run_time_in_minutes, r.target_table) == \
            ("completed", 1, 0, 2.37, None)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {TABLE}")


def test_v4_retention_deletes_only_old_records_of_the_same_parameters(delta_spark):
    spark = delta_spark
    _create(spark)
    try:
        now = datetime.now(timezone.utc)
        old = now - timedelta(days=400)
        records = []
        for run_id, category, logged in [("old_misc", "MISC", old), ("new_misc", "MISC", now),
                                         ("old_acct", "ACCT", old), ("old_pattern", "MIS%", old)]:
            records.append(dict(RUN_INFO, run_id=run_id, run_data_sync_category=category, record_type="run",
                                logged_at_utc=logged, run_status="completed"))
        assert dif.write_log_records(spark, TABLE, records) is True
        assert dif.delete_old_log_records(spark, TABLE, RUN_INFO) is True
        left = sorted(r.run_id for r in spark.table(TABLE).collect())
        assert left == ["new_misc", "old_acct", "old_pattern"]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {TABLE}")

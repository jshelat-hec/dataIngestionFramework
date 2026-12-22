"""
Version 4 item 4.6 (plan L15) on real local Spark and Delta: dedup_scope 'incremental' checks only keys with a row
inserted at or after the cutoff (all rows of those keys, so older copies anywhere are removed) and leaves other keys
alone; the whole-table de-dup then also removes the rest. The cutoff comes from the latest completed table record
in a log table created from tbl_dif_sync_log.sql; a later failed record does not move it (the repair case).
"""
from datetime import datetime, timedelta, timezone

import dataIngestionFramework as dif
from test_u13_dedup_delta import dedup_table, TABLE, _tbl, _remaining, EXPECTED   # noqa: F401 (fixture)
from test_v4_run_log_delta import _create, TABLE as LOG_TABLE


def _utc(spark, literal):
    # the instant Spark stores for a TIMESTAMP literal in this session's time zone
    micros = spark.sql(f"SELECT unix_micros(TIMESTAMP'{literal}')").first()[0]
    return datetime.fromtimestamp(micros / 1_000_000, tz=timezone.utc)


def test_v4_incremental_dedup_checks_only_keys_inserted_since_the_cutoff(dedup_table):
    spark, cmap = dedup_table
    rec = {"dedup_since_utc": _utc(spark, "2026-06-01 00:00:00")}
    assert dif.dedup_target_table(spark, _tbl(), cmap, None, rec) is True
    # A, B and C have rows after the cutoff: their older copies go, also those before the cutoff (a-old, b-old);
    # D has only old rows, so its older copy d-old1 is not checked in this scope
    assert _remaining(spark) == sorted([("A", 1, "a-new2"), ("B", 1, "b-tie1"), ("B", 1, "b-tie2"), ("C", 1, "c-only"),
                                        ("D", 1, "d-old1"), ("D", 1, "d-old2"), ("D", 2, "d2-only")])
    assert (rec["dedup_rows_deleted"], rec["dedup_tied_keys"]) == (3, 1)
    whole = {}
    assert dif.dedup_target_table(spark, _tbl(), cmap, None, whole) is True     # whole table: d-old1 goes too
    assert _remaining(spark) == EXPECTED and whole["dedup_rows_deleted"] == 1


def test_v4_cutoff_after_every_row_changes_nothing(dedup_table):
    spark, cmap = dedup_table
    before = _remaining(spark)
    rec = {"dedup_since_utc": _utc(spark, "2027-01-01 00:00:00")}
    assert dif.dedup_target_table(spark, _tbl(), cmap, None, rec) is True
    assert _remaining(spark) == before and rec["dedup_rows_deleted"] == 0


def test_v4_cutoff_is_the_latest_completed_sync_not_a_later_failed_one(delta_spark):
    spark = delta_spark
    _create(spark)
    try:
        t1 = datetime(2026, 12, 21, 20, 51, 19, tzinfo=timezone.utc)
        base = {"record_type": "table", "run_id": "r", "target_catalog": "c", "target_schema": "s", "target_table": "pra_acct_doc"}
        dif.write_log_records(spark, LOG_TABLE, [
            dict(base, logged_at_utc=t1, table_start_utc=t1 - timedelta(days=1), sync_status="completed"),
            dict(base, logged_at_utc=t1, table_start_utc=t1, sync_status="completed"),
            dict(base, logged_at_utc=t1, table_start_utc=t1 + timedelta(hours=3), sync_status="failed"),
            dict(base, logged_at_utc=t1, table_start_utc=t1 + timedelta(hours=5), sync_status="completed",
                 target_table="other"),
            dict(base, record_type="run", logged_at_utc=t1, table_start_utc=t1 + timedelta(hours=6)),
        ])
        assert dif.get_last_dedup_start(spark, LOG_TABLE, "c", "s", "pra_acct_doc") == t1
        rec = dif.init_sync_rec(type("C", (), dict(source_system="s4p", source_schema="S", source_table="T",
                                                   target_catalog="c", target_schema="s", target_table="pra_acct_doc"))())
        cfg = type("C", (), dict(target_catalog="c", target_schema="s", target_table="pra_acct_doc",
                                 dedup_scope="incremental"))()
        dif.set_dedup_scope(spark, cfg, rec, LOG_TABLE)
        assert (rec["dedup_scope"], rec["dedup_since_utc"]) == ("incremental", t1 - timedelta(minutes=60))
        assert dif.get_last_dedup_start(spark, LOG_TABLE, "c", "s", "never_synced") is None
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {LOG_TABLE}")

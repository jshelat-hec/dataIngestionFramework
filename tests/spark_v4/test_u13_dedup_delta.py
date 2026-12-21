"""
U13: de-dup on real Spark. The first two tests run the de-dup SQL from build_dedup_queries on a temporary view
(no Delta needed). The others run dedup_target_table end to end on a local Delta table (need delta-spark and, on
Windows, Hadoop's hadoop.dll; skipped otherwise).
Same data as the Dev scratch test I3 (tests/dev/test_batch2_scratch.py, run 657543865840613): the whole table is
checked (item 2.5), the newest copy of each key is kept, copies that share the newest timestamp are kept as a tie,
and the metrics of the de-dup MERGE (fix plan 2.6) come from the real Delta history.
"""
import logging
from types import SimpleNamespace

import pytest

import dataIngestionFramework as dif

TABLE = "spark_catalog.default.zz_dif_dedup_local"
ROWS = [  # key, val, created
    ("A", 1, "a-old", "2026-01-01 00:00:00"), ("A", 1, "a-new1", "2026-07-01 00:00:00"), ("A", 1, "a-new2", "2026-07-02 00:00:00"),
    ("B", 1, "b-old", "2026-01-01 00:00:00"), ("B", 1, "b-tie1", "2026-07-02 00:00:00"), ("B", 1, "b-tie2", "2026-07-02 00:00:00"),
    ("C", 1, "c-only", "2026-07-01 00:00:00"),
    ("D", 1, "d-old1", "2026-01-01 00:00:00"), ("D", 1, "d-old2", "2026-01-02 00:00:00"),
    ("D", 2, "d2-only", "2026-01-01 00:00:00"),        # same K1, other /X/K2: a different key
]
MAP_SCHEMA = ("src_column_name string, tgt_column_name string, tgt_column_position int, tgt_pk_column_name string, "
              "tgt_pk_column_position int, dml_action string")


def _tbl():
    return SimpleNamespace(target_catalog="spark_catalog", target_schema="default", target_table="zz_dif_dedup_local")


@pytest.fixture
def dedup_table(delta_spark):
    spark = delta_spark
    spark.sql(f"DROP TABLE IF EXISTS {TABLE}")
    spark.sql(f"""CREATE TABLE {TABLE} (`K1` STRING NOT NULL, `/X/K2` INT NOT NULL, val STRING,
                  zdtim_created_utc TIMESTAMP, zdtim_updated_utc TIMESTAMP) USING DELTA
                  TBLPROPERTIES ('delta.columnMapping.mode' = 'name', 'delta.enableDeletionVectors' = 'true')""")
    values = ", ".join(f"('{k}', {k2}, '{v}', TIMESTAMP'{ts}', TIMESTAMP'{ts}')" for k, k2, v, ts in ROWS)
    spark.sql(f"INSERT INTO {TABLE} VALUES {values}")
    cmap = spark.createDataFrame([
        ("K1", "K1", 1, "K1", 1, None),
        ("/X/K2", "/X/K2", 2, "/X/K2", 2, None),
        ("val", "val", 3, None, None, None),
        (None, "zdtim_created_utc", 4, None, None, "insert"),
        (None, "zdtim_updated_utc", 5, None, None, "insert,update"),
    ], MAP_SCHEMA)
    yield spark, cmap
    spark.sql(f"DROP TABLE IF EXISTS {TABLE}")


def _remaining(spark):
    return sorted((r.K1, r["/X/K2"], r.val) for r in spark.table(TABLE).collect())


def _deletes(spark):
    # de-dup commits: MERGE ... WHEN MATCHED THEN DELETE since fix plan 2.6
    return spark.sql(f"DESCRIBE HISTORY {TABLE}").filter("operation = 'MERGE'").collect()


EXPECTED = sorted([("A", 1, "a-new2"), ("B", 1, "b-tie1"), ("B", 1, "b-tie2"), ("C", 1, "c-only"),
                   ("D", 1, "d-old2"), ("D", 2, "d2-only")])


# ---------------------------------------------------------------- without Delta: the de-dup SQL on real Spark

ROWS_SCHEMA = "K1 string, `/X/K2` int, val string, zdtim_created_utc timestamp"


@pytest.fixture
def dedup_rows(spark):
    from datetime import datetime
    df = spark.createDataFrame([(k, k2, v, datetime.fromisoformat(ts)) for k, k2, v, ts in ROWS], ROWS_SCHEMA)
    df.createOrReplaceTempView("zz_dif_dedup_rows")
    q = dif.build_dedup_queries("zz_dif_dedup_rows", "dif_dupkeys_zz_dif_dedup_rows", ["K1", "/X/K2"],
                                "`zdtim_created_utc`")
    spark.sql(q["view"])
    yield spark, q
    spark.catalog.dropTempView("dif_dupkeys_zz_dif_dedup_rows")
    spark.catalog.dropTempView("zz_dif_dedup_rows")


def test_u13_dedup_sql_counts_rows_to_delete_and_ties(dedup_rows):
    spark, q = dedup_rows
    row = spark.sql(q["stats"]).first()
    assert (row["rows_to_delete"], row["tied_keys"]) == (4, 1)


def test_u13_dedup_sql_deletes_exactly_the_older_copies(dedup_rows):
    # the MERGE's ON condition, run as a join: the target rows it matches and deletes
    spark, q = dedup_rows
    merge = " ".join(q["merge"].split())
    on = merge.split(" ON ", 1)[1].split(" WHEN MATCHED", 1)[0]
    select = f"SELECT tgt.val FROM zz_dif_dedup_rows AS tgt JOIN dif_dupkeys_zz_dif_dedup_rows AS dup ON {on}"
    assert sorted(r.val for r in spark.sql(select).collect()) == ["a-new1", "a-old", "b-old", "d-old1"]
    kept = {v for _, _, v, _ in ROWS} - {"a-new1", "a-old", "b-old", "d-old1"}
    assert kept == {v for _, _, v in EXPECTED}


# ---------------------------------------------------------------- with Delta: dedup_target_table end to end

def test_u13_dedup_whole_table_keeps_newest_and_ties(dedup_table, caplog):
    spark, cmap = dedup_table
    sync_rec = {"records_inserted": 0}              # 2.5: nothing loaded in this run; de-dup still runs
    lg = logging.getLogger("u13_dedup")
    with caplog.at_level(logging.INFO, logger="u13_dedup"):
        assert dif.dedup_target_table(spark, _tbl(), cmap, lg, sync_rec) is True
    assert _remaining(spark) == EXPECTED
    assert sync_rec["dedup_rows_deleted"] == 4 and sync_rec["dedup_tied_keys"] == 1
    assert "1 key(s) have more than one copy with the same newest" in caplog.text
    assert '"numTargetRowsDeleted": "4"' in caplog.text               # MERGE metrics from the real Delta history
    assert len(_deletes(spark)) == 1
    assert spark.catalog.listTables("default") is not None
    assert "dif_dupkeys_zz_dif_dedup_local" not in [t.name for t in spark.catalog.listTables()]   # view dropped


def test_u13_dedup_second_call_changes_nothing(dedup_table):
    spark, cmap = dedup_table
    assert dif.dedup_target_table(spark, _tbl(), cmap, None, {"records_inserted": 0}) is True
    sync_rec = {"records_inserted": 0}
    assert dif.dedup_target_table(spark, _tbl(), cmap, None, sync_rec) is True
    assert _remaining(spark) == EXPECTED
    assert sync_rec["dedup_rows_deleted"] == 0 and len(_deletes(spark)) == 1


def test_u13_dedup_repairs_older_copies_from_an_earlier_run(dedup_table):
    # a later run with new rows for other keys still removes the older copies left behind (failed de-dup earlier)
    spark, cmap = dedup_table
    spark.sql(f"INSERT INTO {TABLE} VALUES ('E', 1, 'e-new', current_timestamp(), current_timestamp())")
    sync_rec = {"records_inserted": 1}
    assert dif.dedup_target_table(spark, _tbl(), cmap, None, sync_rec) is True
    assert _remaining(spark) == sorted(EXPECTED + [("E", 1, "e-new")])
    assert sync_rec["dedup_rows_deleted"] == 4


def test_u13_dedup_without_insert_audit_column_fails(dedup_table, caplog):
    # fix plan 5.19: a keyed table without its insert audit column fails instead of being skipped
    spark, cmap = dedup_table
    no_audit = cmap.filter("dml_action is null")
    sync_rec = {}
    lg = logging.getLogger("u13_noaudit")
    with caplog.at_level(logging.ERROR, logger="u13_noaudit"):
        assert dif.dedup_target_table(spark, _tbl(), no_audit, lg, sync_rec) is False
    assert "No insert audit column" in caplog.text and "no insert audit column" in sync_rec["error"]
    assert len(_remaining(spark)) == len(ROWS) and _deletes(spark) == []

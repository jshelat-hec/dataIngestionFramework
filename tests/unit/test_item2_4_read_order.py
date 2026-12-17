"""
Unit tests for fix-plan item 2.4: the paged source read is ordered by the target primary key when the source
has none (for example SAPHANADB.ACDOCA, whose key is added to the target by post_creation_sql).
Run: uv run --no-project --with pytest --with pandas pytest tests/unit -q

Uses the Spark stand-ins of test_batch5_9_to_5_13 (column helpers) and test_item2_3_4_2_truncate_metrics
(sync_table_data).
"""
import logging

import dataIngestionFramework as dif
from test_batch5_9_to_5_13 import COLUMN_MAP, _DF, _map_row, fake_spark_functions  # noqa: F401 (fixture)
from test_item2_3_4_2_truncate_metrics import _FakeSpark, _tbl

# ACDOCA-like column map: no source primary key; target key RCLNT, RLDNR (from post_creation_sql), not in order
ACDOCA_MAP = [
    _map_row("RLDNR", 2, None, "RLDNR", 2, 2),
    _map_row("RCLNT", 1, None, "RCLNT", 1, 1),
    _map_row("HSL", 3, None, "HSL", 3, None),
    _map_row(None, None, None, "zdtim_created_utc", 4, None, dml="insert"),
]


def test_2_4_source_key_is_used_when_present(fake_spark_functions):
    assert dif.build_read_order_by(_DF(COLUMN_MAP), "c.s.t") == 'order by src."MANDT", src."/PRA/DOC_NO"'


def test_2_4_target_key_used_when_source_has_none(fake_spark_functions, caplog):
    lg = logging.getLogger("t24a")
    with caplog.at_level(logging.INFO, logger="t24a"):
        assert dif.build_read_order_by(_DF(ACDOCA_MAP), "c.s.acdoca", lg) == 'order by src."RCLNT", src."RLDNR"'
    assert "ordered by its primary key (RCLNT, RLDNR)" in caplog.text


def test_2_4_target_key_with_special_characters_is_quoted(fake_spark_functions):
    rows = [_map_row("/PRA/DOC_NO", 2, None, "/PRA/DOC_NO", 2, 2), _map_row("MANDT", 1, None, "MANDT", 1, 1)]
    assert dif.build_read_order_by(_DF(rows), "c.s.t") == 'order by src."MANDT", src."/PRA/DOC_NO"'


def test_2_4_no_key_anywhere_reads_without_order_by(fake_spark_functions, caplog):
    rows = [_map_row("A", 1, None, "A", 1, None), _map_row("B", 2, None, "B", 2, None)]
    lg = logging.getLogger("t24b")
    with caplog.at_level(logging.WARNING, logger="t24b"):
        assert dif.build_read_order_by(_DF(rows), "c.s.t", lg) == ""
    assert "No primary key in the source or in c.s.t" in caplog.text


def test_2_4_target_key_with_computed_column_is_not_used(fake_spark_functions, caplog):
    rows = [_map_row("RCLNT", 1, None, "RCLNT", 1, 1),
            _map_row("RCLNT_RLDNR", 3, None, "RCLNT_RLDNR", 3, 2, expr="(src.RCLNT||src.RLDNR)")]
    lg = logging.getLogger("t24c")
    with caplog.at_level(logging.WARNING, logger="t24c"):
        assert dif.build_read_order_by(_DF(rows), "c.s.t", lg) == ""
    assert "RCLNT_RLDNR" in caplog.text and "not source columns" in caplog.text


def test_2_4_target_key_column_missing_in_source_is_not_used(fake_spark_functions):
    rows = [_map_row("RCLNT", 1, None, "RCLNT", 1, 1), _map_row(None, None, None, "OLD_KEY", 2, 2)]
    assert dif.build_read_order_by(_DF(rows), "c.s.t") == ""


def test_2_4_sync_table_data_reads_in_target_key_order(fake_spark_functions, monkeypatch):
    monkeypatch.setattr(dif, "get_src_columns_as_list", lambda *a, **k: 'src."RCLNT", src."RLDNR", src."HSL"')
    monkeypatch.setattr(dif, "get_src_additional_columns_as_list", lambda *a, **k: "")
    monkeypatch.setattr(dif, "get_operation_metrics_on_target_table",
                        lambda spark, table, metric_filter=None, lg=None: {"numOutputRows": "3"})
    spark = _FakeSpark()
    tbl = _tbl(source_table="ACDOCA", target_table="acdoca", load_type=None)
    sync_rec = dif.init_sync_rec(tbl)
    sync_rec["load_type"] = "append"
    assert dif.sync_table_data(spark, {"url": "x"}, tbl, _DF(ACDOCA_MAP), sync_rec, None) is True
    reads = [q for q in spark.jdbc_queries if q.startswith("select src.")]
    assert len(reads) == 1
    assert 'from SAPHANADB."ACDOCA" as src WHERE 1=1 order by src."RCLNT", src."RLDNR" limit 10 offset 0' in reads[0]

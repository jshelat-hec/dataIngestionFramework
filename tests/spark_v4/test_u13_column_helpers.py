"""
U13: the column helpers on a real Spark DataFrame. The same cases as the U5 tests in
tests/unit/test_batch5_9_to_5_13.py, which use a hand-written stand-in for DataFrame and pyspark functions;
these confirm the stand-in matches Spark (filters, NULL ordering, multi-column order, quoting, aliasing).
"""
import pytest

import dataIngestionFramework as dif

F = dif.func
SCHEMA = ("src_column_name string, src_column_position int, src_pk_column_name string, src_pk_column_position int, "
          "tgt_column_name string, tgt_column_position int, tgt_pk_column_name string, tgt_pk_column_position int, "
          "dml_action string, src_column_expression string")


def _row(src=None, src_pos=None, src_pk_pos=None, tgt=None, tgt_pos=None, tgt_pk_pos=None, dml=None, expr=None):
    return (src, src_pos, src if src_pk_pos else None, src_pk_pos, tgt, tgt_pos, tgt if tgt_pk_pos else None,
            tgt_pk_pos, dml, expr)


# Same rows as COLUMN_MAP in tests/unit/test_batch5_9_to_5_13.py, deliberately not in position order
COLUMN_MAP = [
    _row("/PRA/DOC_NO", 3, 2, "/PRA/DOC_NO", 3, 2),
    _row("MANDT", 1, 1, "MANDT", 1, 1),
    _row("BUKRS", 2, None, "BUKRS", 2, None),
    _row("NEW_IN_SOURCE", 4, None, None, None, None),
    _row("GJAHR", 5, 3, None, None, None),
    _row("RCLNT_RLDNR", 7, None, "RCLNT_RLDNR", 7, None, expr="(src.RCLNT||src.RLDNR)"),
    _row("ZDB_LC_TIMESTAMP", 6, None, "ZDB_LC_TIMESTAMP", 6, None, expr="cast(src.TIMESTAMP/1000000 as int)"),
    _row(None, None, None, "zdtim_updated_utc", 9, None, dml="insert,update"),
    _row(None, None, None, "zdtim_created_utc", 8, None, dml="insert"),
]


@pytest.fixture(scope="module")
def cmap(spark):
    return spark.createDataFrame(COLUMN_MAP, SCHEMA)


def test_u13_clause_source_list_filtered_ordered_quoted(cmap):
    flt = F.col("src_column_name").isNotNull() & F.col("tgt_column_name").isNotNull() & F.col("src_column_expression").isNull()
    assert dif.build_column_clause(cmap, "src_column_name", None, flt, "src_column_position", "asc", "src", "", '"', "No") == \
        'src."MANDT", src."BUKRS", src."/PRA/DOC_NO"'


def test_u13_clause_no_filter_orders_by_position(cmap):
    rows = cmap.filter(F.col("src_column_position").isNotNull())
    assert dif.build_column_clause(rows, "src_column_name", None, None, "src_column_position") == \
        "`MANDT`, `BUKRS`, `/PRA/DOC_NO`, `NEW_IN_SOURCE`, `GJAHR`, `ZDB_LC_TIMESTAMP`, `RCLNT_RLDNR`"


def test_u13_clause_null_names_without_filter_become_none_text(cmap):
    # without a filter, rows whose column is NULL are listed as `None`; callers always filter (documents the edge)
    out = dif.build_column_clause(cmap, "src_column_name", None, None, "tgt_column_position")
    parts = out.split(", ")
    assert sorted(parts[:2]) == ["`GJAHR`", "`NEW_IN_SOURCE`"]        # NULL target position sorts first (asc)
    assert parts[2:] == ["`MANDT`", "`BUKRS`", "`/PRA/DOC_NO`", "`ZDB_LC_TIMESTAMP`", "`RCLNT_RLDNR`", "`None`", "`None`"]


def test_u13_clause_descending_puts_nulls_last(spark):
    df = spark.createDataFrame([("A", 1), ("B", None), ("C", 2)], "src_column_name string, p int")
    assert dif.build_column_clause(df, "src_column_name", None, None, "p", "desc", "", "", "") == "C, A, B"
    assert dif.build_column_clause(df, "src_column_name", None, None, "p", "asc", "", "", "") == "B, A, C"


def test_u13_clause_order_forms(spark, cmap):
    flt = F.col("src_pk_column_name").isNotNull()
    assert dif.build_column_clause(cmap, "src_column_name", None, flt, "src_pk_column_position", "desc", "", "", "") == \
        "GJAHR, /PRA/DOC_NO, MANDT"
    assert dif.build_column_clause(cmap, "src_column_name", None, flt, ("src_pk_column_position", "asc"), "desc", "", "", "") == \
        "MANDT, /PRA/DOC_NO, GJAHR"
    df = spark.createDataFrame([("B", 2, 2), ("A", 1, 1), ("C", 3, 1)], "src_column_name string, src_column_position int, grp int")
    assert dif.build_column_clause(df, "src_column_name", None, None, [("grp", "asc"), ("src_column_position", "desc")],
                                   "asc", "", "", "") == "C, A, B"


def test_u13_clause_join_form(cmap):
    flt = F.col("src_column_name").isNotNull() & F.col("tgt_column_name").isNotNull() & \
        F.col("dml_action").isNull() & F.col("src_column_expression").isNull()
    assert dif.build_column_clause(cmap, "tgt_column_name", "src_column_name", flt, "tgt_column_position",
                                   "asc", "tgt", "src", "`", "No") == \
        "tgt.`MANDT` = src.`MANDT` and tgt.`BUKRS` = src.`BUKRS` and tgt.`/PRA/DOC_NO` = src.`/PRA/DOC_NO`"


def test_u13_clause_target_only_form(cmap):
    assert dif.build_column_clause(cmap, None, "tgt_column_name", F.col("dml_action").isNotNull(), "tgt_column_position",
                                   "asc", "", "tgt", "`", "No") == "tgt.`zdtim_created_utc`, tgt.`zdtim_updated_utc`"


def test_u13_clause_aliasing(cmap):
    assert dif.build_column_clause(cmap, "src_column_expression", None, F.col("src_column_expression").isNotNull(),
                                   "src_column_position", "asc", "", "", "", "Yes") == \
        "cast(src.TIMESTAMP/1000000 as int) as ZDB_LC_TIMESTAMP, (src.RCLNT||src.RLDNR) as RCLNT_RLDNR"


def test_u13_clause_rlike_filter_and_empty_result(cmap):
    assert dif.build_column_clause(cmap, "tgt_column_name", None, F.col("dml_action").rlike(r"\binsert\b"),
                                   "tgt_column_position") == "`zdtim_created_utc`, `zdtim_updated_utc`"
    assert dif.build_column_clause(cmap, "tgt_column_name", None, F.col("dml_action").rlike(r"\bdelete\b"),
                                   "tgt_column_position") == ""


def test_u13_clause_missing_column_returns_empty_string(spark, capsys):
    df = spark.createDataFrame([(1,)], "src_column_position int")
    assert dif.build_column_clause(df, "src_column_name", None, None, "src_column_position") == ""
    assert "Function: build_column_clause Error:" in capsys.readouterr().out


def test_u13_helpers_used_by_the_read_and_dedup(cmap):
    assert dif.get_src_columns_as_list(cmap, "src") == 'src."MANDT", src."BUKRS", src."/PRA/DOC_NO"'
    assert dif.get_src_pkey_columns_as_list(cmap, "src", "asc", '"', "No") == 'src."MANDT", src."/PRA/DOC_NO"'
    assert dif.get_src_additional_columns_as_list(cmap, "", "asc", "", "Yes") == \
        "cast(src.TIMESTAMP/1000000 as int) as ZDB_LC_TIMESTAMP, (src.RCLNT||src.RLDNR) as RCLNT_RLDNR"
    assert dif.build_read_order_by(cmap, "c.s.t") == 'order by src."MANDT", src."/PRA/DOC_NO"'
    assert dif.get_tgt_pkey_column_names(cmap) == ["MANDT", "/PRA/DOC_NO"]
    assert dif.get_insert_timestamp_column(cmap) == "`zdtim_created_utc`"


def test_u13_read_order_falls_back_to_target_key(spark):
    rows = [_row("RLDNR", 2, None, "RLDNR", 2, 2), _row("RCLNT", 1, None, "RCLNT", 1, 1), _row("HSL", 3, None, "HSL", 3, None)]
    assert dif.build_read_order_by(spark.createDataFrame(rows, SCHEMA), "c.s.acdoca") == 'order by src."RCLNT", src."RLDNR"'


def test_u13_helpers_empty_without_matching_columns(spark):
    audit_only = spark.createDataFrame([r for r in COLUMN_MAP if r[8]], SCHEMA)
    assert dif.get_src_columns_as_list(audit_only, "src") == ""
    assert dif.get_src_pkey_columns_as_list(audit_only, "src") == ""
    assert dif.get_src_additional_columns_as_list(audit_only) == ""

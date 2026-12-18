"""
U13: local PySpark tests for the four functions that need real DataFrames:
load_source_table_columns, load_target_table_cluster_columns, load_target_table_columns, build_column_map.

Only exec_query is replaced: it returns DataFrames shaped like the real query results (the HANA metadata query,
the information_schema query and DESCRIBE EXTENDED). The DESCRIBE EXTENDED "Table Properties" values are copied
from Dev tables bi_test.db_jobctl.tj30, tj30t and pra_acc_doc_hdr (read 2026-12-18), shortened after the
clustering keys. Run: see tests/spark/conftest.py.
"""
import json
import logging
from types import SimpleNamespace

import pytest

import dataIngestionFramework as dif

SRC_SCHEMA = ("src_column_name string, src_column_position int, src_data_type string, src_null_status string, "
              "src_pk_column_name string, src_pk_column_position int, tgt_data_type string, tgt_null_status string, "
              "src_column_comment string")
TGT_SCHEMA = "tgt_column_name string, tgt_column_position int, tgt_pk_column_name string, tgt_pk_column_position int"
DESCRIBE_SCHEMA = "col_name string, data_type string, comment string"

PROPS_TJ30 = ('[clusteringColumns=[["MANDT"],["STSMA"],["ESTAT"]],delta.autoOptimize.optimizeWrite=true,'
              'delta.columnMapping.mode=name,delta.enableDeletionVectors=true,delta.minWriterVersion=7]')
PROPS_TJ30T = ('[clusterByAuto=true,clusteringColumns=[],delta.autoOptimize.optimizeWrite=true,'
               'delta.columnMapping.mode=name,delta.minWriterVersion=7]')
PROPS_NONE = "[delta.autoOptimize.optimizeWrite=true,delta.columnMapping.mode=name,delta.minWriterVersion=7]"
PROPS_SPECIAL = '[clusteringColumns=[["/PRA/DOC_NO"],["MANDT"]],delta.columnMapping.mode=name]'

# Source columns as the HANA metadata query returns them (positions from 1; key MANDT, BUKRS)
SOURCE_ROWS = [
    ("MANDT", 1, "NVARCHAR", "NOT NULL", "MANDT", 1, "string", "NOT NULL", "Client"),
    ("BUKRS", 2, "NVARCHAR", "NOT NULL", "BUKRS", 2, "string", "NOT NULL", "Company Code"),
    ("AMT", 3, "DECIMAL", "NULL", None, None, "decimal(23,2)", "", "Amount"),
    ("NEWCOL", 4, "NVARCHAR", "NULL", None, None, "string", "", "Added in SAP after the table was created"),
]
# Target columns as target_table_metadata_query returns them (information_schema position + 1)
TARGET_ROWS = [
    ("MANDT", 1, "MANDT", 1),
    ("BUKRS", 2, "BUKRS", 2),
    ("AMT", 3, None, None),
    ("MANDT_BUKRS", 4, None, None),          # computed column
    ("OLDCOL", 5, None, None),               # in the target only
    ("zdtim_created_utc", 6, None, None),    # audit columns
    ("zdtim_updated_utc", 7, None, None),
]
AUDIT = [{"tgt_column": "zdtim_created_utc", "dml_action": "insert"},
         {"tgt_column": "zdtim_updated_utc", "dml_action": "insert,update"}]
COMPUTED = [{"tgt_column": "MANDT_BUKRS", "src_column_expression": "(src.MANDT||src.BUKRS)"}]


def _tbl(**extra):
    base = dict(source_schema="SAPHANADB", source_table="ZTEST", target_catalog="c", target_schema="s",
                target_table="ztest", computed_column=json.dumps(COMPUTED), audit_columns=json.dumps(AUDIT),
                source_table_metadata_query="select * from sys.table_columns where c.schema_name = '{source_schema}' "
                                            "and c.table_name = '{source_table}'",
                target_table_metadata_query="SELECT ... WHERE c.table_catalog = '{target_catalog}' "
                                            "AND c.table_schema = '{target_schema}' AND c.table_name = '{target_table}'")
    base.update(extra)
    return SimpleNamespace(**base)


class _Queries:
    """Stand-in for exec_query: returns the prepared DataFrame for each kind of query and records the calls."""

    def __init__(self, spark, source=SOURCE_ROWS, target=TARGET_ROWS, properties=PROPS_TJ30, describe_rows=None):
        self.spark, self.calls = spark, []
        self.source = None if source is None else spark.createDataFrame(source, SRC_SCHEMA)
        self.target = None if target is None else spark.createDataFrame(target, TGT_SCHEMA)
        if describe_rows is None:
            describe_rows = [("MANDT", "string", None), ("", "", ""), ("# Detailed Table Information", "", "")]
            if properties is not None:
                describe_rows.append(("Table Properties", properties, ""))
        self.describe = spark.createDataFrame(describe_rows, DESCRIBE_SCHEMA)

    def __call__(self, dif_spark, jdbc_option, query_str, lg=None, raise_on_error=False, args=None):
        self.calls.append((bool(jdbc_option), query_str))
        if query_str.startswith("DESCRIBE EXTENDED"):
            return self.describe
        return self.source if jdbc_option else self.target


def _target_with_audit(spark, df_tgt):
    """The audit join of load_data_from_source_system (dml_action per audit column)."""
    df_audit = spark.createDataFrame([(a["tgt_column"], a["dml_action"]) for a in AUDIT],
                                     "tgt_column string, dml_action string")
    return df_tgt.join(df_audit, df_tgt["tgt_column_name"] == df_audit["tgt_column"], "left").drop(df_audit["tgt_column"])


def _by_name(df, column):
    return {r[column]: r.asDict() for r in df.collect()}


# ---------------------------------------------------------------- load_source_table_columns

def test_u13_source_columns_returned_and_cached(spark, monkeypatch):
    q = _Queries(spark)
    monkeypatch.setattr(dif, "exec_query", q)
    df = dif.load_source_table_columns(spark, {"url": "jdbc:sap://x"}, _tbl())
    assert [r.src_column_name for r in df.orderBy("src_column_position").collect()] == ["MANDT", "BUKRS", "AMT", "NEWCOL"]
    assert df.is_cached
    assert q.calls == [(True, "select * from sys.table_columns where c.schema_name = 'SAPHANADB' "
                              "and c.table_name = 'ZTEST'")]


def test_u13_source_columns_empty_is_none(spark, monkeypatch):
    monkeypatch.setattr(dif, "exec_query", _Queries(spark, source=[]))
    assert dif.load_source_table_columns(spark, {"url": "x"}, _tbl()) is None


def test_u13_source_columns_query_error_is_none_and_logged(spark, monkeypatch, caplog):
    monkeypatch.setattr(dif, "exec_query", lambda *a, **k: None)      # exec_query returns None after an error
    lg = logging.getLogger("u13_src")
    with caplog.at_level(logging.ERROR, logger="u13_src"):
        assert dif.load_source_table_columns(spark, {"url": "x"}, _tbl(), lg) is None
    assert "load_source_table_columns" in caplog.text


# ---------------------------------------------------------------- load_target_table_cluster_columns

@pytest.mark.parametrize("properties, expected", [
    (PROPS_TJ30, [("MANDT", 1), ("STSMA", 2), ("ESTAT", 3)]),
    (PROPS_SPECIAL, [("/PRA/DOC_NO", 1), ("MANDT", 2)]),
])
def test_u13_cluster_columns_from_table_properties(spark, monkeypatch, properties, expected):
    q = _Queries(spark, properties=properties)
    monkeypatch.setattr(dif, "exec_query", q)
    df = dif.load_target_table_cluster_columns(spark, "c.s.ztest")
    assert sorted((r.tgt_cluster_column_name, r.tgt_cluster_column_position) for r in df.collect()) == sorted(expected)
    assert q.calls == [(False, "DESCRIBE EXTENDED c.s.ztest")]


@pytest.mark.parametrize("properties", [PROPS_TJ30T, PROPS_NONE, None, "", '[clusteringColumns=[],delta.x=1]'])
def test_u13_cluster_columns_none_when_auto_or_absent(spark, monkeypatch, properties):
    monkeypatch.setattr(dif, "exec_query", _Queries(spark, properties=properties))
    assert dif.load_target_table_cluster_columns(spark, "c.s.ztest") is None


def test_u13_cluster_columns_empty_describe_is_none(spark, monkeypatch):
    monkeypatch.setattr(dif, "exec_query", _Queries(spark, describe_rows=[]))
    assert dif.load_target_table_cluster_columns(spark, "c.s.ztest") is None


def test_u13_cluster_columns_describe_error_is_none_and_logged(spark, monkeypatch, caplog):
    monkeypatch.setattr(dif, "exec_query", lambda *a, **k: None)
    lg = logging.getLogger("u13_cl")
    with caplog.at_level(logging.ERROR, logger="u13_cl"):
        assert dif.load_target_table_cluster_columns(spark, "c.s.ztest", lg) is None
    assert "DESCRIBE EXTENDED c.s.ztest" in caplog.text


# ---------------------------------------------------------------- load_target_table_columns

def test_u13_target_columns_with_clustering(spark, monkeypatch):
    q = _Queries(spark, properties='[clusteringColumns=[["BUKRS"],["MANDT"]],delta.x=1]')
    monkeypatch.setattr(dif, "exec_query", q)
    df = dif.load_target_table_columns(spark, _tbl())
    rows = df.collect()
    assert [r.tgt_column_name for r in rows] == [r[0] for r in TARGET_ROWS]          # ordered by position
    cols = _by_name(df, "tgt_column_name")
    assert (cols["BUKRS"]["tgt_cluster_column_name"], cols["BUKRS"]["tgt_cluster_column_position"]) == ("BUKRS", 1)
    assert (cols["MANDT"]["tgt_cluster_column_name"], cols["MANDT"]["tgt_cluster_column_position"]) == ("MANDT", 2)
    assert cols["AMT"]["tgt_cluster_column_name"] is None
    assert (cols["MANDT"]["tgt_pk_column_name"], cols["MANDT"]["tgt_pk_column_position"]) == ("MANDT", 1)
    assert df.is_cached
    assert q.calls[1] == (False, "SELECT ... WHERE c.table_catalog = 'c' AND c.table_schema = 's' AND c.table_name = 'ztest'")


def test_u13_target_columns_without_clustering_have_typed_empty_cluster_fields(spark, monkeypatch):
    monkeypatch.setattr(dif, "exec_query", _Queries(spark, properties=PROPS_TJ30T))
    df = dif.load_target_table_columns(spark, _tbl())
    types = dict(df.dtypes)
    assert types["tgt_cluster_column_name"] == "string" and types["tgt_cluster_column_position"] == "int"
    assert all(r.tgt_cluster_column_name is None and r.tgt_cluster_column_position is None for r in df.collect())


def test_u13_target_columns_blank_name_becomes_null(spark, monkeypatch):
    monkeypatch.setattr(dif, "exec_query", _Queries(spark, target=[("MANDT", 1, "MANDT", 1), ("", 2, None, None)],
                                                    properties=PROPS_NONE))
    names = [r.tgt_column_name for r in dif.load_target_table_columns(spark, _tbl()).collect()]
    assert names == ["MANDT", None]


def test_u13_target_columns_missing_table_is_none(spark, monkeypatch):
    monkeypatch.setattr(dif, "exec_query", _Queries(spark, target=[], properties=PROPS_NONE))
    assert dif.load_target_table_columns(spark, _tbl()) is None


# ---------------------------------------------------------------- build_column_map

def _column_map(spark, monkeypatch, tbl=None, caplog=None):
    q = _Queries(spark, properties=PROPS_NONE)
    monkeypatch.setattr(dif, "exec_query", q)
    tbl = tbl or _tbl()
    df_src = dif.load_source_table_columns(spark, {"url": "x"}, tbl)
    df_tgt = _target_with_audit(spark, dif.load_target_table_columns(spark, tbl))
    lg = logging.getLogger("u13_map")
    return dif.build_column_map(tbl, df_src, df_tgt, lg)


def test_u13_column_map_matches_source_and_target(spark, monkeypatch):
    cmap = _column_map(spark, monkeypatch)
    assert cmap is not None and cmap.is_cached
    rows = cmap.collect()
    assert len(rows) == 8              # 3 matched, 1 source only, 1 computed, 1 target only, 2 audit
    m = {(r.src_column_name, r.tgt_column_name): r for r in rows}
    for name in ("MANDT", "BUKRS", "AMT"):
        assert (name, name) in m and m[(name, name)].src_column_expression is None
    assert m[("MANDT", "MANDT")].src_pk_column_position == 1 and m[("MANDT", "MANDT")].tgt_pk_column_position == 1


def test_u13_column_map_computed_column(spark, monkeypatch):
    cmap = _column_map(spark, monkeypatch)
    row = [r for r in cmap.collect() if r.tgt_column_name == "MANDT_BUKRS"][0]
    assert row.src_column_name == "MANDT_BUKRS"                    # alias
    assert row.src_column_expression == "(src.MANDT||src.BUKRS)"
    assert row.src_column_position == 4                            # takes the target position


def test_u13_column_map_source_only_and_target_only_rows(spark, monkeypatch, caplog):
    with caplog.at_level(logging.WARNING, logger="u13_map"):
        cmap = _column_map(spark, monkeypatch)
    rows = cmap.collect()
    new = [r for r in rows if r.src_column_name == "NEWCOL"][0]
    assert new.tgt_column_name is None
    assert "Column(s): NEWCOL in SAPHANADB.ZTEST not found in c.s.ztest" in caplog.text
    old = [r for r in rows if r.tgt_column_name == "OLDCOL"][0]
    assert old.src_column_name is None and old.src_column_expression is None
    audit = {r.tgt_column_name: r.dml_action for r in rows if r.dml_action}
    assert audit == {"zdtim_created_utc": "insert", "zdtim_updated_utc": "insert,update"}


def test_u13_column_map_feeds_the_read_and_dedup_helpers(spark, monkeypatch):
    # the helpers that build the source read and de-dup SQL, on the real column map
    cmap = _column_map(spark, monkeypatch)
    assert dif.get_src_columns_as_list(cmap, "src") == 'src."MANDT", src."BUKRS", src."AMT"'
    assert dif.get_src_additional_columns_as_list(cmap, "", "asc", "", "Yes") == "(src.MANDT||src.BUKRS) as MANDT_BUKRS"
    assert dif.build_read_order_by(cmap, "c.s.ztest") == 'order by src."MANDT", src."BUKRS"'
    assert dif.get_tgt_pkey_column_names(cmap) == ["MANDT", "BUKRS"]
    assert dif.get_insert_timestamp_column(cmap) == "`zdtim_created_utc`"


def test_u13_column_map_without_computed_columns(spark, monkeypatch):
    cmap = _column_map(spark, monkeypatch, tbl=_tbl(computed_column=None))
    rows = cmap.collect()
    assert all(r.src_column_expression is None for r in rows)
    computed_target = [r for r in rows if r.tgt_column_name == "MANDT_BUKRS"][0]
    assert computed_target.src_column_name is None          # not configured: a target-only column
    assert dif.get_src_additional_columns_as_list(cmap) == ""


def test_u13_column_map_two_computed_columns(spark, monkeypatch):
    computed = COMPUTED + [{"tgt_column": "OLDCOL", "src_column_expression": "cast(src.AMT as int)"}]
    cmap = _column_map(spark, monkeypatch, tbl=_tbl(computed_column=json.dumps(computed)))
    exprs = {r.tgt_column_name: (r.src_column_name, r.src_column_expression, r.src_column_position)
             for r in cmap.collect() if r.src_column_expression}
    assert exprs == {"MANDT_BUKRS": ("MANDT_BUKRS", "(src.MANDT||src.BUKRS)", 4),
                     "OLDCOL": ("OLDCOL", "cast(src.AMT as int)", 5)}


def test_u13_column_map_missing_required_column_is_none(spark, monkeypatch, caplog):
    q = _Queries(spark, properties=PROPS_NONE)
    monkeypatch.setattr(dif, "exec_query", q)
    tbl = _tbl()
    df_src = dif.load_source_table_columns(spark, {"url": "x"}, tbl)
    df_tgt = dif.load_target_table_columns(spark, tbl)          # without the audit join: no dml_action column
    lg = logging.getLogger("u13_req")
    with caplog.at_level(logging.ERROR, logger="u13_req"):
        assert dif.build_column_map(tbl, df_src, df_tgt, lg) is None
    assert "dml_action" in caplog.text


@pytest.mark.parametrize("computed", ['[{"tgt_column": }]', '[{"tgt_column": "MANDT_BUKRS"}]'])
def test_u13_column_map_bad_computed_column_is_none(spark, monkeypatch, caplog, computed):
    # invalid JSON, or an entry without src_column_expression
    with caplog.at_level(logging.ERROR, logger="u13_map"):
        assert _column_map(spark, monkeypatch, tbl=_tbl(computed_column=computed)) is None
    assert "Error in build_column_map" in caplog.text

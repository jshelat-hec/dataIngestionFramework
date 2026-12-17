"""
Unit tests for fix-plan batch 5, items 5.1 to 5.8:
5.1 one empty-or-NULL rule for timestamp_expression / timestamp_query
5.2 timestamp adjustment for TIMESTAMP, TIMESTAMPL, date-only and HANA TIMESTAMP text
5.3 no timestamp token left in the WHERE clause
5.4 NULL batch_size defaults to 1,000,000
5.5 unsupported load_type is warned about and ignored
5.6 post-sync SQL metrics come from the post-sync commit and match its operation
5.7 no COMMENT clause when tgt_column_comment is missing
5.8 "Post-sync SQL Time (min)" (and rows) formatted in the summary
Run: uv run --no-project --with pytest --with pandas pytest tests/unit -q
"""
import json
import logging
import re
from types import SimpleNamespace

import pandas as pd
import pytest

import dataIngestionFramework as dif


# ---------------------------------------------------------------- fakes

class _FakeWriter:
    def __init__(self, spark):
        self.spark = spark

    def format(self, *a):
        return self

    def mode(self, *a):
        return self

    def option(self, *a):
        return self

    def saveAsTable(self, name):
        self.spark.writes.append(name)


class _FakeDF:
    def __init__(self, rows, spark=None):
        self.rows = rows
        self.spark = spark

    def collect(self):
        return self.rows

    def head(self, n=1):
        return self.rows[:n]

    @property
    def write(self):
        return _FakeWriter(self.spark)


class _FakeReader:
    def __init__(self, spark):
        self.spark = spark
        self.query = None

    def format(self, *a):
        return self

    def options(self, **k):
        return self

    def option(self, key, value):
        if key == "query":
            self.query = value
        return self

    def load(self):
        self.spark.jdbc_queries.append(self.query)
        if self.query.startswith("select count(*)"):
            return _FakeDF([(5,)], self.spark)
        return _FakeDF([], self.spark)


class _FakeSpark:
    def __init__(self, fail_sql=None):
        self.fail_sql = fail_sql
        self.sql_queries = []
        self.jdbc_queries = []
        self.writes = []

    @property
    def read(self):
        return _FakeReader(self)

    def sql(self, query):
        self.sql_queries.append(query)
        if self.fail_sql and self.fail_sql in query:
            raise RuntimeError("[PARSE_SYNTAX_ERROR] bad post-sync sql")
        if "unix_micros" in query:
            return _FakeDF([(1_000_000,)], self)
        return _FakeDF([], self)


def _tbl(**extra):
    base = dict(source_system="s4p", source_schema="SAPHANADB", source_table="TJ30", target_catalog="c",
                target_schema="s", target_table="tj30", filter_expression=None, timestamp_expression=None,
                timestamp_query=None, load_type=None, batch_size=10, partition_expression=None,
                timestamp_adjustment_minutes=0, post_sync_sql=None, computed_column=None, audit_columns=None)
    base.update(extra)
    return SimpleNamespace(**base)


def _patch_columns(monkeypatch, rows_written="3"):
    monkeypatch.setattr(dif, "get_src_columns_as_list", lambda *a, **k: 'src."MANDT"')
    monkeypatch.setattr(dif, "get_src_additional_columns_as_list", lambda *a, **k: "")
    monkeypatch.setattr(dif, "get_src_pkey_columns_as_list", lambda *a, **k: 'src."MANDT"')
    monkeypatch.setattr(dif, "get_operation_metrics_on_target_table",
                        lambda spark, table, metric_filter=None, lg=None: {"numOutputRows": rows_written})


# ---------------------------------------------------------------- 5.1: one empty-or-NULL rule

@pytest.mark.parametrize("value, expected", [(None, False), ("", False), ("   ", False), ("\n", False),
                                             ("x", True), (0, True), (1000, True)])
def test_5_1_has_value(value, expected):
    assert dif.has_value(value) is expected


@pytest.mark.parametrize("expr, query, expected", [
    (None, None, False), ("", "", False), ("  ", None, False), (None, " ", False),
    ("TIMESTAMP >= {_tstmp_token1_}", None, True), (None, "select max(TIMESTAMP) from", True),
])
def test_5_1_is_incremental(expr, query, expected):
    assert dif.is_incremental(_tbl(timestamp_expression=expr, timestamp_query=query)) is expected


def test_5_1_empty_strings_mean_wipenload(monkeypatch):
    called = []
    monkeypatch.setattr(dif, "read_timestamp_value", lambda *a, **k: called.append(1) or True)
    sync_rec = dif.init_sync_rec(_tbl())
    assert dif.get_target_table_timestamp(None, _tbl(timestamp_expression="", timestamp_query="  "), sync_rec) is True
    assert sync_rec["load_type"] == "wipeNload"
    assert called == []                                   # no timestamp read for a wipeNload table


def test_5_1_empty_filter_expression_adds_nothing():
    sync_rec = dif.init_sync_rec(_tbl())
    assert dif.build_where_clause_for_sync(_tbl(filter_expression="  "), sync_rec) == "WHERE 1=1"


# ---------------------------------------------------------------- 5.2: timestamp formats

@pytest.mark.parametrize("value, minutes, expected", [
    ("20261217", 1, "20261216"),                              # date only: previous day (5.14 kept)
    ("20261217103000", 1, "20261217102900"),                  # SAP TIMESTAMP (DEC 15)
    ("20261217000030", 1, "20261216235930"),                  # crosses midnight
    ("20261217103000.1234567", 1, "20261217102900.1234567"),  # SAP TIMESTAMPL (DEC 21,7), fraction kept
    ("2026-12-17 10:30:00", 5, "2026-12-17 10:25:00"),        # HANA TIMESTAMP text
    ("2026-12-17 10:30:00.123000", 5, "2026-12-17 10:25:00.123000"),
    ("2026-12-17T10:30:00", 5, "2026-12-17T10:25:00"),        # ISO separator kept
    ("20261217103000", -1, "20261217102900"),                 # sign ignored, as before
    (" 20261217103000 ", 1, "20261217102900"),                # surrounding blanks ignored
])
def test_5_2_adjust_timestamp_value(value, minutes, expected):
    assert dif.adjust_timestamp_value(value, minutes) == expected


@pytest.mark.parametrize("value", ["2026/12/17", "1734430200", "20261217 103000", "abc"])
def test_5_2_unsupported_format_raises_clear_error(value):
    with pytest.raises(ValueError, match="Unsupported timestamp format"):
        dif.adjust_timestamp_value(value, 1)


def _timestamps(monkeypatch, ts1, ts2):
    def fake_read(spark, tbl, sync_rec, lg=None):
        sync_rec["target_timestamp1"] = ts1
        sync_rec["target_timestamp2"] = ts2
        return True
    monkeypatch.setattr(dif, "read_timestamp_value", fake_read)


def test_5_2_timestampl_adjusted_in_sync_rec(monkeypatch):
    _timestamps(monkeypatch, "20261217103000.1234567", None)
    tbl = _tbl(timestamp_expression="TIMESTAMP >= {_tstmp_token1_}", timestamp_adjustment_minutes=1)
    sync_rec = dif.init_sync_rec(tbl)
    assert dif.get_target_table_timestamp(None, tbl, sync_rec) is True
    assert sync_rec["load_type"] == "append"
    assert sync_rec["target_timestamp1"] == "20261217103000.1234567"
    assert sync_rec["adjusted_target_timestamp1"] == "20261217102900.1234567"
    assert sync_rec["adjusted_target_timestamp2"] is None


def test_5_2_no_adjustment_keeps_value(monkeypatch):
    _timestamps(monkeypatch, "2026-12-17 10:30:00", "20261217")
    tbl = _tbl(timestamp_expression="x", timestamp_adjustment_minutes=0)
    sync_rec = dif.init_sync_rec(tbl)
    assert dif.get_target_table_timestamp(None, tbl, sync_rec) is True
    assert sync_rec["adjusted_target_timestamp1"] == "2026-12-17 10:30:00"
    assert sync_rec["adjusted_target_timestamp2"] == "20261217"


def test_5_2_unsupported_format_fails_table_with_error(monkeypatch, caplog):
    _timestamps(monkeypatch, "2026/12/17 10:30", None)
    tbl = _tbl(timestamp_expression="x", timestamp_adjustment_minutes=1)
    sync_rec = dif.init_sync_rec(tbl)
    lg = logging.getLogger("t52")
    with caplog.at_level(logging.ERROR, logger="t52"):
        assert dif.get_target_table_timestamp(None, tbl, sync_rec, lg) is False
    assert sync_rec["error"].startswith("get_target_table_timestamp: Unsupported timestamp format '2026/12/17 10:30'")
    assert "Unsupported timestamp format" in caplog.text


# ---------------------------------------------------------------- 5.3: no token left in the WHERE clause

EXPR_BOTH = "(CPUDT >= '{_tstmp_token1_}' or AEDAT >= '{_tstmp_token2_}')"


def _where(expr, ts1, ts2, lg=None, filter_expression=None):
    sync_rec = dif.init_sync_rec(_tbl())
    sync_rec["adjusted_target_timestamp1"] = ts1
    sync_rec["adjusted_target_timestamp2"] = ts2
    return dif.build_where_clause_for_sync(_tbl(timestamp_expression=expr, filter_expression=filter_expression),
                                           sync_rec, lg)


def test_5_3_both_tokens_replaced():
    assert _where(EXPR_BOTH, "20261216", "20261215") == \
        "WHERE 1=1 AND (CPUDT >= '20261216' or AEDAT >= '20261215')"


def test_5_3_one_token_missing_skips_filter_and_warns(caplog):
    lg = logging.getLogger("t53")
    with caplog.at_level(logging.WARNING, logger="t53"):
        clause = _where(EXPR_BOTH, "20261216", None, lg)
    assert clause == "WHERE 1=1"
    assert "_tstmp_token" not in clause
    assert "Timestamp filter skipped for tj30: no stored value for {_tstmp_token2_}" in caplog.text


def test_5_3_first_sync_no_tokens_stored_reads_all_without_warning(caplog):
    lg = logging.getLogger("t53b")
    with caplog.at_level(logging.WARNING, logger="t53b"):
        assert _where(EXPR_BOTH, None, None, lg) == "WHERE 1=1"
    assert caplog.text == ""


def test_5_3_single_token_expression_uses_only_its_value():
    # only token1 is used; a missing timestamp2 must not block the filter
    assert _where("TIMESTAMP >= {_tstmp_token1_}", "20261217102900", None) == \
        "WHERE 1=1 AND TIMESTAMP >= 20261217102900"


def test_5_3_filter_expression_kept_with_timestamp_filter():
    assert _where("TIMESTAMP >= {_tstmp_token1_}", "1", None, filter_expression="MANDT = '100'") == \
        "WHERE 1=1 and MANDT = '100' AND TIMESTAMP >= 1"


def test_5_3_expression_without_tokens_unchanged_behaviour():
    assert _where("AEDAT >= ADD_DAYS(CURRENT_DATE, -2)", None, None) == "WHERE 1=1"
    assert _where("AEDAT >= ADD_DAYS(CURRENT_DATE, -2)", "x", None) == \
        "WHERE 1=1 AND AEDAT >= ADD_DAYS(CURRENT_DATE, -2)"


# ---------------------------------------------------------------- 5.4: batch_size default

@pytest.mark.parametrize("value, expected", [(None, 1000000), (0, 1000000), (-5, 1000000), ("abc", 1000000),
                                             (500, 500), ("250", 250)])
def test_5_4_get_batch_size(value, expected):
    assert dif.get_batch_size(_tbl(batch_size=value)) == expected
    assert dif.DEFAULT_BATCH_SIZE == 1000000


def test_5_4_null_batch_size_reads_with_default_limit(monkeypatch):
    _patch_columns(monkeypatch)
    spark = _FakeSpark()
    tbl = _tbl(batch_size=None, load_type="wipeNload")
    sync_rec = dif.init_sync_rec(tbl)
    sync_rec["load_type"] = "wipeNload"
    assert dif.sync_table_data(spark, {"url": "x"}, tbl, None, sync_rec, None) is True
    reads = [q for q in spark.jdbc_queries if q.startswith("select src.")]
    assert len(reads) == 1                               # 3 rows < 1,000,000: one batch
    assert "limit 1000000 offset 0" in reads[0]
    assert "None" not in reads[0]
    assert sync_rec["records_inserted"] == 3


# ---------------------------------------------------------------- 5.5: unsupported load_type

def _run_sync(monkeypatch, load_type, inferred, caplog, name):
    _patch_columns(monkeypatch)
    tbl = _tbl(load_type=load_type)
    sync_rec = dif.init_sync_rec(tbl)
    sync_rec["load_type"] = inferred
    lg = logging.getLogger(name)
    with caplog.at_level(logging.WARNING, logger=name):
        assert dif.sync_table_data(_FakeSpark(), {"url": "x"}, tbl, None, sync_rec, lg) is True
    return sync_rec


def test_5_5_unsupported_load_type_warns_and_is_ignored(monkeypatch, caplog):
    sync_rec = _run_sync(monkeypatch, "merge-full", "append", caplog, "t55a")
    assert sync_rec["load_type"] == "append"
    assert "load_type 'merge-full' for c.s.tj30 is not supported and is ignored" in caplog.text


def test_5_5_wipenload_override_no_warning(monkeypatch, caplog):
    sync_rec = _run_sync(monkeypatch, "wipeNload", "append", caplog, "t55b")
    assert sync_rec["load_type"] == "wipeNload"
    assert "not supported" not in caplog.text


@pytest.mark.parametrize("load_type", [None, "", "  "])
def test_5_5_empty_load_type_no_warning(monkeypatch, caplog, load_type):
    sync_rec = _run_sync(monkeypatch, load_type, "append", caplog, f"t55c{load_type!r}")
    assert sync_rec["load_type"] == "append"
    assert "not supported" not in caplog.text


# ---------------------------------------------------------------- 5.6: post-sync SQL metrics

@pytest.mark.parametrize("operation, metrics, expected", [
    ("WRITE", {"numOutputRows": "12"}, 12),
    ("UPDATE", {"numUpdatedRows": "7", "numDeletedRows": "0"}, 7),
    ("DELETE", {"numDeletedRows": "4"}, 4),
    ("MERGE", {"numTargetRowsInserted": "1", "numTargetRowsUpdated": "2", "numTargetRowsDeleted": "3"}, 6),
    ("MERGE", {}, None),
    ("UPDATE", {}, None),
    ("OPTIMIZE", {"numAddedFiles": "1"}, None),
])
def test_5_6_operation_row_count(operation, metrics, expected):
    assert dif.operation_row_count(operation, metrics) == expected


class _FakeHistory:
    def __init__(self, entries):
        self.entries = entries

    def filter(self, condition):
        if condition.startswith("operation IN"):
            names = re.findall(r"'([^']+)'", condition)
            return _FakeHistory([e for e in self.entries if e["operation"] in names])
        match = re.fullmatch(r"version > (\d+)", condition)
        return _FakeHistory([e for e in self.entries if e["version"] > int(match.group(1))])

    def orderBy(self, column, ascending=True):
        return _FakeHistory(sorted(self.entries, key=lambda e: e[column], reverse=not ascending))

    def select(self, *cols):
        return self

    def first(self):
        return self.entries[0] if self.entries else None


class _FakeDeltaTable:
    """History grows when the fake spark runs the post-sync SQL."""
    def __init__(self, store):
        self.store = store

    def history(self, limit=None):
        newest = sorted(self.store["entries"], key=lambda e: e["version"], reverse=True)
        return _FakeHistory(newest[:limit] if limit else newest)


class _PostSyncSpark(_FakeSpark):
    def __init__(self, store, new_commit=None, fail=False):
        super().__init__(fail_sql="UPDATE c.s.bkpf" if fail else None)
        self.store = store
        self.new_commit = new_commit

    def sql(self, query):
        result = super().sql(query)
        if self.new_commit and query.startswith("UPDATE"):
            self.store["entries"].append(self.new_commit)
        return result


def _post_sync_setup(monkeypatch, new_commit=None, fail=False):
    store = {"entries": [
        {"version": 9, "operation": "WRITE", "operationMetrics": {"numOutputRows": "100"}},
        {"version": 10, "operation": "DELETE", "operationMetrics": {"numDeletedRows": "8"}},   # de-dup
    ]}
    monkeypatch.setattr(dif.DeltaTable, "forName", staticmethod(lambda spark, name: _FakeDeltaTable(store)),
                        raising=False)
    return _PostSyncSpark(store, new_commit, fail)


def _logged_metrics(text):
    return dif.extract_json_after(text, "Post-sync SQL Metrics:")


def test_5_6_update_reports_updated_rows_not_earlier_delete(monkeypatch, caplog):
    spark = _post_sync_setup(monkeypatch, {"version": 11, "operation": "UPDATE",
                                           "operationMetrics": {"numUpdatedRows": "25", "numDeletedRows": "0"}})
    lg = logging.getLogger("t56a")
    with caplog.at_level(logging.INFO, logger="t56a"):
        assert dif.run_post_sync_sql(spark, _tbl(target_table="bkpf", post_sync_sql="UPDATE c.s.bkpf SET x = 1"),
                                     lg) is True
    metrics = _logged_metrics(caplog.text)
    assert metrics["operation"] == "UPDATE"
    assert metrics["rows"] == 25
    assert metrics["target_object_name"] == "c.s.bkpf"
    assert "Post-sync SQL for c.s.bkpf completed: post_sync_sql_time_in_minutes" in caplog.text


def test_5_6_no_commit_reports_no_metrics(monkeypatch, caplog):
    spark = _post_sync_setup(monkeypatch, new_commit=None)       # e.g. post-sync SQL on another table
    lg = logging.getLogger("t56b")
    with caplog.at_level(logging.INFO, logger="t56b"):
        assert dif.run_post_sync_sql(spark, _tbl(target_table="bkpf", post_sync_sql="UPDATE c.s.other SET x = 1"),
                                     lg) is True
    assert "Post-sync SQL Metrics:" not in caplog.text           # the de-dup DELETE at version 10 is not reported
    assert "no WRITE/UPDATE/DELETE/MERGE commit on the target table" in caplog.text
    assert "post_sync_sql_time_in_minutes" in caplog.text        # time still logged


def test_5_6_failed_post_sync_sql_returns_false(monkeypatch, caplog):
    spark = _post_sync_setup(monkeypatch, fail=True)
    lg = logging.getLogger("t56c")
    with caplog.at_level(logging.INFO, logger="t56c"):
        assert dif.run_post_sync_sql(spark, _tbl(target_table="bkpf", post_sync_sql="UPDATE c.s.bkpf SET x = 1"),
                                     lg) is False
    assert "bad post-sync sql" in caplog.text
    assert "Post-sync SQL Metrics:" not in caplog.text


@pytest.mark.parametrize("sql", [None, "", "   "])
def test_5_6_empty_post_sync_sql_does_nothing(monkeypatch, sql):
    spark = _post_sync_setup(monkeypatch)
    assert dif.run_post_sync_sql(spark, _tbl(post_sync_sql=sql)) is True
    assert spark.sql_queries == []


SEGMENT = ("Datetime: x | Level: INFO | Message: Sync started for table: c.s.bkpf\n"
           "Datetime: x | Level: INFO | Message: Post-sync SQL for c.s.bkpf completed: post_sync_sql_time_in_minutes 0.25\n"
           "Datetime: x | Level: INFO | Message: Post-sync SQL Metrics: {metrics}\n"
           "Datetime: x | Level: INFO | Message: Sync completed for table: c.s.bkpf\n")
PATTERNS = {
    "sync_start": "Sync started for table:",
    "sync_end": "Sync completed for table:",
    "post_sync_sql_time_re": re.compile(r"Post-sync SQL for ([\w\.]+) completed: post_sync_sql_time_in_minutes (\d+\.\d+)"),
}


def test_5_6_parser_reports_rows_and_operation():
    seg = SEGMENT.format(metrics=json.dumps({"operation": "UPDATE", "rows": 25, "numDeletedRows": "0"}, indent=4))
    row = dif.parse_sync_log_segment(seg, PATTERNS)
    assert row["Post-sync SQL Operation"] == "UPDATE"
    assert row["Post-sync SQL Rows"] == 25
    assert row["Post-sync SQL Time (min)"] == 0.25


def test_5_6_parser_reads_older_logs():
    seg = SEGMENT.format(metrics=json.dumps({"numDeletedRows": "4"}))
    row = dif.parse_sync_log_segment(seg, PATTERNS)
    assert row["Post-sync SQL Rows"] == "4"
    assert row["Post-sync SQL Operation"] is None


# ---------------------------------------------------------------- 5.7: COMMENT only when configured

def _added_column_sql(spark):
    return [q for q in spark.sql_queries if "ADD COLUMN" in q]


def test_5_7_no_comment_clause_when_missing():
    spec = [{"tgt_column": "ZDB_LC_TIMESTAMP", "tgt_column_type": "int", "tgt_column_nullability": "not null",
             "tgt_column_default": None, "src_column_expression": "cast(src.TIMESTAMP/1000000 as int)"},
            {"tgt_column": "C2", "tgt_column_type": "string", "tgt_column_comment": "  "}]
    spark = _FakeSpark()
    assert dif.add_additional_columns(spark, _tbl(computed_column=json.dumps(spec)), "computed columns", None) is True
    added = _added_column_sql(spark)
    assert added == ["ALTER TABLE c.s.tj30 ADD COLUMN ZDB_LC_TIMESTAMP int;",
                     "ALTER TABLE c.s.tj30 ADD COLUMN C2 string;"]
    assert not any("None" in q for q in spark.sql_queries)


def test_5_7_comment_kept_and_escaped():
    spec = [{"dml_action": "insert", "tgt_column": "zdtim_created_utc", "tgt_column_type": "timestamp",
             "tgt_column_comment": 'record "created" timestamp (UTC)'}]
    spark = _FakeSpark()
    assert dif.add_additional_columns(spark, _tbl(audit_columns=json.dumps(spec)), "audit columns", None) is True
    assert _added_column_sql(spark) == [
        'ALTER TABLE c.s.tj30 ADD COLUMN zdtim_created_utc timestamp COMMENT "record \\"created\\" timestamp (UTC)";']


# ---------------------------------------------------------------- 5.8: summary formatting

def test_5_8_post_sync_columns_formatted():
    df = pd.DataFrame([{"Post-sync SQL Time (min)": 0.256, "Post-sync SQL Rows": 1234567, "Sync Time (min)": 1.5},
                       {"Post-sync SQL Time (min)": None, "Post-sync SQL Rows": None, "Sync Time (min)": None}])
    out = dif.format_sync_log_metrics_df(df)
    assert list(out["Post-sync SQL Time (min)"]) == ["0.26", ""]
    assert list(out["Post-sync SQL Rows"]) == ["1,234,567", ""]
    assert list(out["Sync Time (min)"]) == ["1.50", ""]

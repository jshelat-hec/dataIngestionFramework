"""
Unit tests for fix-plan items 2.3 (a failed TRUNCATE stops the table and is reported) and
4.2 (write metrics read from recent Delta history, latest WRITE).
Run: uv run --no-project --with pytest --with pandas pytest tests/unit -q
"""
import logging
import re
from types import SimpleNamespace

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
    def __init__(self, fail_truncate=False):
        self.fail_truncate = fail_truncate
        self.sql_queries = []
        self.jdbc_queries = []
        self.writes = []

    @property
    def read(self):
        return _FakeReader(self)

    def sql(self, query):
        self.sql_queries.append(query)
        if query.lower().startswith("truncate") and self.fail_truncate:
            raise RuntimeError("[TABLE_OR_VIEW_NOT_FOUND] cannot truncate")
        if "unix_micros" in query:
            return _FakeDF([(1_000_000,)], self)
        return _FakeDF([], self)


def _tbl(**extra):
    base = dict(source_system="s4p", source_schema="SAPHANADB", source_table="TJ30", target_catalog="c",
                target_schema="s", target_table="tj30", filter_expression=None, timestamp_expression=None,
                timestamp_query=None, load_type="wipeNload", batch_size=10, partition_expression=None,
                timestamp_adjustment_minutes=0)
    base.update(extra)
    return SimpleNamespace(**base)


def _patch_columns(monkeypatch, metrics=None):
    calls = []
    monkeypatch.setattr(dif, "get_src_columns_as_list", lambda *a, **k: 'src."MANDT"')
    monkeypatch.setattr(dif, "get_src_additional_columns_as_list", lambda *a, **k: "")
    monkeypatch.setattr(dif, "get_src_pkey_columns_as_list", lambda *a, **k: 'src."MANDT"')

    def fake_metrics(spark, table, metric_filter=None, lg=None):
        calls.append(metric_filter)
        return dict(metrics) if metrics is not None else {"numOutputRows": "3"}
    monkeypatch.setattr(dif, "get_operation_metrics_on_target_table", fake_metrics)
    return calls


# ---------------------------------------------------------------- 2.3: failed TRUNCATE

def test_2_3_failed_truncate_stops_table_before_any_write(monkeypatch, caplog):
    _patch_columns(monkeypatch)
    spark = _FakeSpark(fail_truncate=True)
    sync_rec = dif.init_sync_rec(_tbl())
    sync_rec["load_type"] = "wipeNload"
    lg = logging.getLogger("t23a")
    with caplog.at_level(logging.ERROR, logger="t23a"):
        assert dif.sync_table_data(spark, {"url": "x"}, _tbl(), None, sync_rec, lg) is False
    assert spark.writes == []                                           # no rows written
    assert not any(q.startswith("select src.") for q in spark.jdbc_queries)   # no source read
    assert sync_rec["error"].startswith("sync_table_data (truncate target table): ")
    assert "cannot truncate" in sync_rec["error"]
    assert "Query: truncate table c.s.tj30" in caplog.text              # error line from exec_query
    assert "Step: truncate target table" in caplog.text                 # error line from sync_table_data


def test_2_3_successful_truncate_then_write(monkeypatch):
    _patch_columns(monkeypatch)
    spark = _FakeSpark()
    sync_rec = dif.init_sync_rec(_tbl())
    sync_rec["load_type"] = "wipeNload"
    assert dif.sync_table_data(spark, {"url": "x"}, _tbl(), None, sync_rec, None) is True
    assert "truncate table c.s.tj30" in spark.sql_queries
    assert spark.writes == ["c.s.tj30"]
    assert sync_rec["records_inserted"] == 3
    assert sync_rec["error"] is None


def test_2_3_error_names_step_for_other_failures(monkeypatch):
    _patch_columns(monkeypatch)
    spark = _FakeSpark()

    class _BadReader(_FakeReader):
        def load(self):
            raise RuntimeError("HANA is down")
    monkeypatch.setattr(_FakeSpark, "read", property(lambda self: _BadReader(self)))
    sync_rec = dif.init_sync_rec(_tbl())
    assert dif.sync_table_data(spark, {"url": "x"}, _tbl(), None, sync_rec, None) is False
    assert sync_rec["error"].startswith("sync_table_data (count source rows): ")


# ---------------------------------------------------------------- 4.2: write metrics

def test_4_2_sync_reads_latest_write_metrics(monkeypatch):
    calls = _patch_columns(monkeypatch)
    sync_rec = dif.init_sync_rec(_tbl())
    sync_rec["load_type"] = "wipeNload"
    assert dif.sync_table_data(_FakeSpark(), {"url": "x"}, _tbl(), None, sync_rec, None) is True
    assert calls == ["WRITE"]


def test_4_2_missing_write_metrics_fails_table_with_clear_error(monkeypatch):
    _patch_columns(monkeypatch, metrics={})
    sync_rec = dif.init_sync_rec(_tbl())
    sync_rec["load_type"] = "wipeNload"
    assert dif.sync_table_data(_FakeSpark(), {"url": "x"}, _tbl(), None, sync_rec, None) is False
    assert "read write metrics at offset 0" in sync_rec["error"]
    assert "No WRITE operation with numOutputRows in the last 20 history entries" in sync_rec["error"]


class _FakeHistory:
    def __init__(self, entries):
        self.entries = entries

    def filter(self, condition):
        names = re.findall(r"'([^']+)'", condition)
        return _FakeHistory([e for e in self.entries if e["operation"] in names])

    def orderBy(self, column, ascending=True):
        return _FakeHistory(sorted(self.entries, key=lambda e: e[column], reverse=not ascending))

    def select(self, *cols):
        return self

    def first(self):
        return self.entries[0] if self.entries else None


class _FakeDeltaTable:
    limits = []

    def __init__(self, entries):
        self.entries = entries

    def history(self, limit=None):
        _FakeDeltaTable.limits.append(limit)
        newest = sorted(self.entries, key=lambda e: e["version"], reverse=True)
        return _FakeHistory(newest[:limit] if limit else newest)


def test_4_2_metrics_use_history_20_and_latest_matching_operation(monkeypatch):
    entries = [
        {"version": 7, "operation": "WRITE", "operationMetrics": {"numOutputRows": "100"}},
        {"version": 8, "operation": "WRITE", "operationMetrics": {"numOutputRows": "42"}},
        {"version": 9, "operation": "OPTIMIZE", "operationMetrics": {"numAddedFiles": "1"}},  # predictive optimization
        {"version": 10, "operation": "DELETE", "operationMetrics": {"numDeletedRows": "5"}},
    ]
    _FakeDeltaTable.limits = []
    monkeypatch.setattr(dif.DeltaTable, "forName", staticmethod(lambda spark, name: _FakeDeltaTable(entries)),
                        raising=False)
    assert dif.get_operation_metrics_on_target_table(None, "c.s.t", "WRITE") == {"numOutputRows": "42"}
    assert dif.get_operation_metrics_on_target_table(None, "c.s.t", "DELETE") == {"numDeletedRows": "5"}
    assert _FakeDeltaTable.limits == [20, 20]
    assert dif.OPERATION_METRICS_HISTORY_LIMIT == 20


def test_4_2_no_matching_operation_in_recent_history_returns_empty(monkeypatch):
    entries = [{"version": 1, "operation": "WRITE", "operationMetrics": {"numOutputRows": "1"}}] + \
              [{"version": v, "operation": "OPTIMIZE", "operationMetrics": {}} for v in range(2, 30)]
    monkeypatch.setattr(dif.DeltaTable, "forName", staticmethod(lambda spark, name: _FakeDeltaTable(entries)),
                        raising=False)
    assert dif.get_operation_metrics_on_target_table(None, "c.s.t", "WRITE") == {}

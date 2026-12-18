"""
U12: unit tests for functions that had no direct unit test (review 2026-12-17, owner request).
Covers the ones that run without real Spark: the secret-scope options, S3 upload, logging setup, JSON check,
timestamp read and write, object-exists check, table properties, column tags, source timestamps and the Delta
history helpers. build_column_map, load_target_table_columns and load_source_table_columns depend on real
DataFrame operations and are covered by the local PySpark tests in tests/spark (U13) and the Dev runs.
Run: uv run --no-project --with pytest --with pandas pytest tests/unit -q
"""
import json
import logging
import uuid
from types import SimpleNamespace

import pytest

import dataIngestionFramework as dif


# ---------------------------------------------------------------- fakes

class _Result:
    """What spark.sql or a JDBC load returns: supports head, first and collect."""

    def __init__(self, rows=None):
        self.rows = list(rows or [])

    def head(self, n=1):
        return self.rows[:n]

    def first(self):
        return self.rows[0] if self.rows else None

    def collect(self):
        return list(self.rows)


class _Reader:
    def __init__(self, spark):
        self.spark, self.opts, self.query = spark, {}, None

    def format(self, fmt):
        self.fmt = fmt
        return self

    def options(self, **kwargs):
        self.opts.update(kwargs)
        return self

    def option(self, key, value):
        if key == "query":
            self.query = value
        return self

    def load(self):
        self.spark.jdbc_queries.append(self.query)
        result = self.spark.jdbc_result
        if isinstance(result, Exception):
            raise result
        return result


class _Spark:
    """spark.sql returns sql_results[prefix] for the first matching query prefix (an Exception is raised)."""

    def __init__(self, sql_results=None, jdbc_result=None):
        self.sql_results = sql_results or {}
        self.jdbc_result = jdbc_result if jdbc_result is not None else _Result()
        self.queries, self.jdbc_queries = [], []

    @property
    def read(self):
        return _Reader(self)

    def sql(self, query, args=None):
        self.queries.append(" ".join(query.split()))
        for prefix, result in self.sql_results.items():
            if " ".join(query.split()).startswith(prefix):
                if isinstance(result, Exception):
                    raise result
                return result
        return _Result()


def _tbl(**extra):
    base = dict(source_type="saphana", source_system="s4p", source_schema="SAPHANADB", source_table="BKPF",
                target_catalog="c", target_schema="s", target_table="bkpf", dif_timestamps_catalog_schema="c.ts",
                timestamp_query="select max(CPUDT) as t1, max(AEDAT) as t2 from",
                source_table_column_comment_query="SELECT FIELDNAME as src_column_name FROM {source_schema}.DD03VT "
                                                  "WHERE TABNAME = '{source_table}'")
    base.update(extra)
    return SimpleNamespace(**base)


# ---------------------------------------------------------------- get_source_system_option

class _Secrets:
    def get(self, scope, key):
        return f"{scope}:{key}"


def test_u12_source_options_jdbc(monkeypatch):
    monkeypatch.setattr(dif, "dbutils", SimpleNamespace(secrets=_Secrets()))
    assert dif.get_source_system_option("saphana-s4p") == {
        "user": "saphana-s4p:user", "password": "saphana-s4p:password",
        "url": "saphana-s4p:jdbc_url", "driver": "saphana-s4p:jdbc_driver_class"}


def test_5_18_snowflake_options_removed(monkeypatch):
    # fix plan 5.18 (owner, 2026-12-17): no Snowflake branch; every scope gives the four JDBC options
    monkeypatch.setattr(dif, "dbutils", SimpleNamespace(secrets=_Secrets()))
    assert set(dif.get_source_system_option("snowflake")) == {"user", "password", "url", "driver"}
    source = open(dif.__file__, encoding="utf-8").read()
    assert "sfURL" not in source and "sfWarehouse" not in source


def test_u12_source_options_missing_secret_raises(monkeypatch):
    def missing(scope, key):
        raise RuntimeError(f"Secret does not exist with scope: {scope} and key: {key}")
    monkeypatch.setattr(dif, "dbutils", SimpleNamespace(secrets=SimpleNamespace(get=missing)))
    with pytest.raises(RuntimeError, match="Secret does not exist"):
        dif.get_source_system_option("saphana-s4p")


# ---------------------------------------------------------------- upload_logfile_to_s3

def test_u12_upload_log_to_s3(monkeypatch, capsys):
    calls = []
    client = SimpleNamespace(upload_file=lambda *a: calls.append(a))
    monkeypatch.setattr(dif, "boto3", SimpleNamespace(client=lambda service: calls.append(service) or client))
    dif.upload_logfile_to_s3("/tmp/run.log", "bucket", "saphana_s4p/run.log")
    assert calls == ["s3", ("/tmp/run.log", "bucket", "saphana_s4p/run.log")]
    assert "s3://bucket/saphana_s4p/run.log" in capsys.readouterr().out


def test_u12_upload_log_to_s3_error_is_printed_not_raised(monkeypatch, capsys):
    def fail(*a):
        raise RuntimeError("AccessDenied")
    monkeypatch.setattr(dif, "boto3", SimpleNamespace(client=lambda service: SimpleNamespace(upload_file=fail)))
    dif.upload_logfile_to_s3("/tmp/run.log", "bucket", "x.log")
    assert "Error uploading log to S3: AccessDenied" in capsys.readouterr().out


# ---------------------------------------------------------------- setup_logging

def _close(logger):
    for handler in list(logger.handlers):
        handler.close()
        logger.removeHandler(handler)


def test_u12_setup_logging_creates_dir_and_file_handler(tmp_path):
    prefix = f"u12_{uuid.uuid4().hex}"
    log_dir = tmp_path / "logs"
    log_file = log_dir / "run.log"
    lg, handler = dif.setup_logging("INFO", prefix, str(log_dir), str(log_file))
    try:
        assert lg.name == prefix and lg.level == logging.INFO and lg.propagate is False
        assert handler.baseFilename == str(log_file)
        lg.info("hello")
        handler.flush()
        line = log_file.read_text(encoding="utf-8")
        assert "Level: INFO" in line and "Message: hello" in line
    finally:
        _close(lg)


def test_u12_setup_logging_replaces_old_file(tmp_path):
    log_file = tmp_path / "run.log"
    log_file.write_text("old run\n", encoding="utf-8")
    lg, handler = dif.setup_logging("INFO", f"u12_{uuid.uuid4().hex}", str(tmp_path), str(log_file))
    try:
        lg.info("new")
        handler.flush()
        assert "old run" not in log_file.read_text(encoding="utf-8")
    finally:
        _close(lg)


def test_u12_setup_logging_reuses_existing_handler(tmp_path):
    prefix = f"u12_{uuid.uuid4().hex}"
    lg1, h1 = dif.setup_logging("INFO", prefix, str(tmp_path), str(tmp_path / "a.log"))
    try:
        lg2, h2 = dif.setup_logging("INFO", prefix, str(tmp_path), str(tmp_path / "b.log"))
        assert lg2 is lg1 and h2 is h1 and len(lg1.handlers) == 1
    finally:
        _close(lg1)


def test_u12_setup_logging_invalid_level(tmp_path, capsys):
    assert dif.setup_logging("VERBOSE", "u12_bad", str(tmp_path), str(tmp_path / "x.log")) == (None, None)
    assert "Invalid logtype: VERBOSE" in capsys.readouterr().out


# ---------------------------------------------------------------- validate_source_system_table_data

@pytest.mark.parametrize("value", ['[{"tgt_column": "X"}]', "[]", "", None])
def test_u12_json_check_valid_or_empty(value):
    assert dif.validate_source_system_table_data(value) == ""


def test_u12_json_check_invalid_json_returns_the_error(caplog):
    lg = logging.getLogger("u12_json")
    with caplog.at_level(logging.ERROR, logger="u12_json"):
        err = dif.validate_source_system_table_data('[{"tgt_column": }]', lg)
    assert isinstance(err, json.JSONDecodeError)
    assert "validate_source_system_table_data" in caplog.text


def test_u12_json_check_wrong_type_returns_the_error():
    assert isinstance(dif.validate_source_system_table_data(123), TypeError)


# ---------------------------------------------------------------- read_timestamp_value / write_timestamp_value

def test_u12_read_timestamps_found():
    spark = _Spark({"SELECT timestamp1": _Result([{"timestamp1": "20261216", "timestamp2": "20261215"}])})
    sync_rec = {}
    assert dif.read_timestamp_value(spark, _tbl(), sync_rec) is True
    assert sync_rec == {"target_timestamp1": "20261216", "target_timestamp2": "20261215"}
    assert spark.queries == ["SELECT timestamp1, timestamp2 FROM c.ts.saphana_s4p_timestamps WHERE "
                             "target_catalog = 'c' AND target_schema = 's' AND target_table = 'bkpf'"]


def test_u12_read_timestamps_no_row():
    sync_rec = {"target_timestamp1": "x", "target_timestamp2": "y"}
    assert dif.read_timestamp_value(_Spark(), _tbl(), sync_rec) is True
    assert sync_rec == {"target_timestamp1": None, "target_timestamp2": None}


def test_u12_read_timestamps_query_error_returns_false(caplog):
    spark = _Spark({"SELECT timestamp1": RuntimeError("TABLE_OR_VIEW_NOT_FOUND")})
    lg = logging.getLogger("u12_read")
    with caplog.at_level(logging.ERROR, logger="u12_read"):
        assert dif.read_timestamp_value(spark, _tbl(), {}, lg) is False
    assert "TABLE_OR_VIEW_NOT_FOUND" in caplog.text


@pytest.mark.parametrize("t1, t2, expected1, expected2", [
    ("20261217", "20261216", "'20261217'", "'20261216'"),
    (None, None, "NULL", "NULL"),
    ("None", "", "NULL", "NULL"),          # str(None) from the source read is written as NULL
])
def test_u12_write_timestamps_merge(t1, t2, expected1, expected2):
    spark = _Spark()
    assert dif.write_timestamp_value(spark, _tbl(), {"source_timestamp1": t1, "source_timestamp2": t2}) is True
    merge = spark.queries[0]
    assert merge.startswith("MERGE INTO c.ts.saphana_s4p_timestamps AS tgt")
    assert f"{expected1} AS timestamp1, {expected2} AS timestamp2" in merge
    assert "'c' AS target_catalog, 's' AS target_schema, 'bkpf' AS target_table" in merge
    assert "WHEN MATCHED THEN UPDATE SET zdtim_updated_utc = current_timestamp()" in merge
    assert "WHEN NOT MATCHED THEN INSERT" in merge


def test_u12_write_timestamps_error_returns_false(caplog):
    spark = _Spark({"MERGE INTO": RuntimeError("DELTA_CONCURRENT_APPEND")})
    lg = logging.getLogger("u12_write")
    with caplog.at_level(logging.ERROR, logger="u12_write"):
        assert dif.write_timestamp_value(spark, _tbl(), {"source_timestamp1": "1", "source_timestamp2": "2"}, lg) is False
    assert "DELTA_CONCURRENT_APPEND" in caplog.text


# ---------------------------------------------------------------- target_object_exists

def test_u12_object_exists():
    assert dif.target_object_exists(_Spark({"SELECT 1": _Result([{"x": 1}])}), "SELECT 1 FROM t") == 1


def test_u12_object_missing():
    assert dif.target_object_exists(_Spark(), "SELECT 1 FROM t") == 0


def test_u12_object_check_error():
    assert dif.target_object_exists(_Spark({"SELECT 1": RuntimeError("no access")}), "SELECT 1 FROM t") == -1


# ---------------------------------------------------------------- set_target_table_properties

def test_u12_table_properties():
    spark = _Spark()
    assert dif.set_target_table_properties(spark, _tbl()) is True
    assert spark.queries == [
        "ALTER TABLE c.s.bkpf SET TBLPROPERTIES('delta.feature.allowColumnDefaults' = 'supported')",
        "ALTER TABLE c.s.bkpf SET TBLPROPERTIES('delta.dataSkippingNumIndexedCols' = '-1')",
        "ALTER TABLE c.s.bkpf SET TBLPROPERTIES('delta.ColumnMapping.Mode' = 'name')",
        "ALTER TABLE c.s.bkpf SET TBLPROPERTIES('delta.autoOptimize.optimizeWrite' = 'true')",
        "ALTER TABLE c.s.bkpf SET TBLPROPERTIES('delta.enableDeletionVectors' = 'true')",
    ]


def test_u12_table_properties_failure_is_logged_and_continues(caplog):
    spark = _Spark({"ALTER TABLE c.s.bkpf SET TBLPROPERTIES('delta.ColumnMapping": RuntimeError("protocol")})
    lg = logging.getLogger("u12_props")
    with caplog.at_level(logging.ERROR, logger="u12_props"):
        assert dif.set_target_table_properties(spark, _tbl(), lg) is True      # D2: log and continue
    assert len(spark.queries) == 5 and "protocol" in caplog.text


# ---------------------------------------------------------------- add_target_table_column_tags

def test_u12_column_tags():
    rows = [SimpleNamespace(src_column_name="BUKRS", rollname="BUKRS", domname="BUKRS", checktable="T001"),
            SimpleNamespace(src_column_name="/PRA/X", rollname="ZROLL", domname=" ", checktable=None),
            SimpleNamespace(src_column_name="NOTAGS", rollname="", domname=None, checktable="  ")]
    spark = _Spark(jdbc_result=_Result(rows))
    assert dif.add_target_table_column_tags(spark, {"url": "x"}, _tbl()) is True
    assert spark.jdbc_queries == ["SELECT FIELDNAME as src_column_name FROM SAPHANADB.DD03VT WHERE TABNAME = 'BKPF'"]
    assert spark.queries == [
        'ALTER TABLE c.s.bkpf ALTER COLUMN `BUKRS` SET TAGS ("rollname" = "BUKRS", "domname" = "BUKRS", "checktable" = "T001");',
        'ALTER TABLE c.s.bkpf ALTER COLUMN `/PRA/X` SET TAGS ("rollname" = "ZROLL");',
    ]


def test_u12_column_tags_source_error_returns_false():
    spark = _Spark(jdbc_result=RuntimeError("HANA down"))
    assert dif.add_target_table_column_tags(spark, {"url": "x"}, _tbl()) is False
    assert spark.queries == []


# ---------------------------------------------------------------- get_source_table_timestamp

def test_u12_source_timestamps_appends_table_after_from():
    spark = _Spark(jdbc_result=_Result([("20261217", "20261216")]))
    sync_rec = {}
    assert dif.get_source_table_timestamp(spark, {"url": "x"}, _tbl(), sync_rec) is True
    assert spark.jdbc_queries == ['select max(CPUDT) as t1, max(AEDAT) as t2 from SAPHANADB."BKPF"']
    assert sync_rec == {"source_timestamp1": "20261217", "source_timestamp2": "20261216"}


def test_u12_source_timestamps_full_query_unchanged_and_values_as_text():
    query = "select max(TIMESTAMP), null from SAPHANADB.ACDOCA"
    spark = _Spark(jdbc_result=_Result([(20261217194601, None)]))
    sync_rec = {}
    assert dif.get_source_table_timestamp(spark, {"url": "x"}, _tbl(timestamp_query=query), sync_rec) is True
    assert spark.jdbc_queries == [query]
    assert sync_rec == {"source_timestamp1": "20261217194601", "source_timestamp2": None}


def test_u12_source_timestamps_empty_result():
    sync_rec = {}
    assert dif.get_source_table_timestamp(_Spark(jdbc_result=_Result([])), {"url": "x"}, _tbl(), sync_rec) is True
    assert sync_rec == {"source_timestamp1": None, "source_timestamp2": None}


def test_u12_source_timestamps_one_column_query_fails_table(caplog):
    # the query must return two columns; one column is an error, not a silent NULL
    spark = _Spark(jdbc_result=_Result([("20261217",)]))
    lg = logging.getLogger("u12_srcts")
    with caplog.at_level(logging.ERROR, logger="u12_srcts"):
        assert dif.get_source_table_timestamp(spark, {"url": "x"}, _tbl(), {}, lg) is False
    assert "get_source_table_timestamp" in caplog.text


def test_u12_source_timestamps_read_error_returns_false():
    spark = _Spark(jdbc_result=RuntimeError("HANA down"))
    assert dif.get_source_table_timestamp(spark, {"url": "x"}, _tbl(), {}) is False


# ---------------------------------------------------------------- get_latest_table_version / get_latest_table_operation

class _History:
    def __init__(self, entries):
        self.entries = entries

    def filter(self, condition):
        if condition.startswith("operation IN"):
            names = condition[condition.index("(") + 1:condition.rindex(")")].replace("'", "").split(", ")
            return _History([e for e in self.entries if e["operation"] in names])
        if condition.startswith("version >"):
            limit = int(condition.split(">")[1])
            return _History([e for e in self.entries if e["version"] > limit])
        raise AssertionError(f"unexpected filter {condition}")

    def orderBy(self, column, ascending=True):
        return _History(sorted(self.entries, key=lambda e: e[column], reverse=not ascending))

    def select(self, *cols):
        return self

    def first(self):
        return self.entries[0] if self.entries else None


class _DeltaTable:
    limits = []

    def __init__(self, entries):
        self.entries = entries

    def history(self, limit=None):
        _DeltaTable.limits.append(limit)
        newest = sorted(self.entries, key=lambda e: e["version"], reverse=True)
        return _History(newest[:limit] if limit else newest)


ENTRIES = [
    {"version": 5, "operation": "WRITE", "operationMetrics": {"numOutputRows": "10"}},
    {"version": 6, "operation": "DELETE", "operationMetrics": {"numDeletedRows": "2"}},
    {"version": 7, "operation": "OPTIMIZE", "operationMetrics": {}},
    {"version": 8, "operation": "UPDATE", "operationMetrics": {"numUpdatedRows": "4"}},
]


def _delta(monkeypatch, entries=ENTRIES, error=None):
    def for_name(spark, name):
        if error:
            raise error
        return _DeltaTable(entries)
    _DeltaTable.limits = []
    monkeypatch.setattr(dif.DeltaTable, "forName", staticmethod(for_name), raising=False)


def test_u12_latest_version(monkeypatch):
    _delta(monkeypatch)
    assert dif.get_latest_table_version(None, "c.s.t") == 8
    assert _DeltaTable.limits == [1]


def test_u12_latest_version_error_returns_none(monkeypatch, caplog):
    _delta(monkeypatch, error=RuntimeError("not a Delta table"))
    lg = logging.getLogger("u12_ver")
    with caplog.at_level(logging.WARNING, logger="u12_ver"):
        assert dif.get_latest_table_version(None, "c.s.t", lg) is None
    assert "not a Delta table" in caplog.text


def test_u12_latest_operation_newest_matching(monkeypatch):
    _delta(monkeypatch)
    op = dif.get_latest_table_operation(None, "c.s.t", ["WRITE", "DELETE"])
    assert op == {"version": 6, "operation": "DELETE", "operationMetrics": {"numDeletedRows": "2"}}
    assert _DeltaTable.limits == [20]


def test_u12_latest_operation_after_version(monkeypatch):
    _delta(monkeypatch)
    assert dif.get_latest_table_operation(None, "c.s.t", ["WRITE", "DELETE"], after_version=6) is None
    assert dif.get_latest_table_operation(None, "c.s.t", ["UPDATE"], after_version=6)["version"] == 8


def test_u12_latest_operation_error_returns_none(monkeypatch):
    _delta(monkeypatch, error=RuntimeError("boom"))
    assert dif.get_latest_table_operation(None, "c.s.t", ["WRITE"]) is None

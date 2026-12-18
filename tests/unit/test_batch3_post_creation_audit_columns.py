"""
Unit tests for fix-plan batch 3: items 3.1 (post_creation_sql runs in Databricks) and
3.4 (audit_columns validated once per run; df_audit built with an explicit schema).
Run: uv run --no-project --with pytest --with pandas pytest tests/unit -q
"""
import json
import logging
from types import SimpleNamespace

import pytest

import dataIngestionFramework as dif

AUDIT = json.dumps([
    {"dml_action": "insert", "tgt_column": "zdtim_created_utc", "tgt_column_type": "timestamp",
     "tgt_column_default": "current_timestamp()", "tgt_column_nullability": "not null"},
    {"dml_action": "insert,update", "tgt_column": "zdtim_updated_utc", "tgt_column_type": "timestamp",
     "tgt_column_default": None, "tgt_column_nullability": "not null"},
])


class _Spark:
    def __init__(self, fail_sql=False):
        self.sql_queries = []
        self.jdbc_queries = []
        self.created = []
        self.fail_sql = fail_sql

    def sql(self, query):
        self.sql_queries.append(query)
        if self.fail_sql:
            raise RuntimeError("[PARSE_SYNTAX_ERROR] bad post_creation_sql")
        return SimpleNamespace(collect=lambda: [])

    @property
    def read(self):
        spark = self

        class _Reader:
            def format(self, *a):
                return self

            def options(self, **k):
                return self

            def option(self, key, value):
                spark.jdbc_queries.append(value)
                return self

            def load(self):
                return SimpleNamespace(collect=lambda: [])
        return _Reader()

    def createDataFrame(self, data, schema=None):
        self.created.append((data, schema))
        return _FakeFrame()


class _FakeFrame:
    def __getitem__(self, name):
        return SimpleNamespace(__eq__=lambda self, other: True)

    def select(self, *cols):
        return self

    def join(self, *a, **k):
        return self

    def drop(self, *a):
        return self

    def unpersist(self):
        return self


def _tbl(**extra):
    base = dict(source_system="s4p", source_schema="SAPHANADB", source_table="ACDOCA", target_catalog="c",
                target_schema="s", target_table="acdoca", computed_column=None, audit_columns=AUDIT,
                timestamp_expression="(TIMESTAMP >= {_tstmp_token1_})", timestamp_query="select max(TIMESTAMP) from",
                post_creation_sql="alter table c.s.acdoca add primary key (RCLNT, RLDNR)",
                target_table_exists_query="exists {target_catalog}.{target_schema}.{target_table}",
                target_table_pkey_exists_query="pkey {target_catalog}.{target_schema}.{target_table}",
                s3bucket_log_path=None)
    base.update(extra)
    return SimpleNamespace(**base)


def _patch_create(monkeypatch, calls):
    monkeypatch.setattr(dif, "target_object_exists", lambda spark, q, lg=None: 0 if q.startswith("exists") else 1)
    monkeypatch.setattr(dif, "create_target_table", lambda *a, **k: True)
    monkeypatch.setattr(dif, "add_target_table_comments",
                        lambda spark, jdbc, tbl, lg=None: calls.append(("comments", jdbc)) or True)
    monkeypatch.setattr(dif, "add_target_table_column_tags",
                        lambda spark, jdbc, tbl, lg=None: calls.append(("tags", jdbc)) or True)
    monkeypatch.setattr(dif, "add_additional_columns",
                        lambda spark, tbl, column_type, lg=None: calls.append((column_type, None)) or True)
    monkeypatch.setattr(dif, "write_timestamp_value", lambda *a, **k: calls.append(("timestamps", None)) or True)


# ---------------------------------------------------------------- 3.1: post_creation_sql

def test_3_1_post_creation_sql_runs_with_spark_sql_not_jdbc(monkeypatch, caplog):
    calls = []
    _patch_create(monkeypatch, calls)
    spark = _Spark()
    jdbc = {"url": "jdbc:sap://hana"}
    lg = logging.getLogger("t31a")
    with caplog.at_level(logging.INFO, logger="t31a"):
        assert dif.check_and_create_target_table(spark, jdbc, _tbl(), None, dif.init_sync_rec(_tbl()), lg) == "Yes"
    assert spark.sql_queries == ["alter table c.s.acdoca add primary key (RCLNT, RLDNR)"]
    assert spark.jdbc_queries == []                                   # nothing sent to HANA
    assert ("comments", jdbc) in calls and ("tags", jdbc) in calls    # comments and tags still read from HANA
    assert "post_creation_sql applied to c.s.acdoca" in caplog.text


def test_3_1_post_creation_sql_runs_before_computed_and_audit_columns(monkeypatch):
    calls = []
    _patch_create(monkeypatch, calls)
    spark = _Spark()
    original_sql = spark.sql
    spark.sql = lambda q: calls.append(("post_creation_sql", None)) or original_sql(q)
    dif.check_and_create_target_table(spark, {"url": "x"}, _tbl(), None, dif.init_sync_rec(_tbl()), None)
    order = [c[0] for c in calls]
    assert order.index("post_creation_sql") < order.index("computed columns") < order.index("audit columns")


def test_5_19_failed_post_creation_sql_drops_the_new_table(monkeypatch, caplog):
    # fix plan 5.19 (owner, 2026-12-18): was log-and-continue (3.1); now the new, empty table is dropped and fails
    calls = []
    _patch_create(monkeypatch, calls)
    spark = _Spark(fail_sql=True)
    sync_rec = dif.init_sync_rec(_tbl())
    lg = logging.getLogger("t31c")
    with caplog.at_level(logging.INFO, logger="t31c"):
        result = dif.check_and_create_target_table(spark, {"url": "x"}, _tbl(), None, sync_rec, lg)
    assert result == "No"
    assert "bad post_creation_sql" in caplog.text
    assert "post_creation_sql applied" not in caplog.text
    assert "DROP TABLE IF EXISTS c.s.acdoca" in spark.sql_queries
    assert sync_rec["error"] == "check_and_create_target_table: post_creation_sql failed; new table c.s.acdoca dropped"
    assert not any(c[0] in ("computed columns", "audit columns", "timestamps") for c in calls)


def test_3_1_no_post_creation_sql_runs_nothing(monkeypatch):
    calls = []
    _patch_create(monkeypatch, calls)
    spark = _Spark()
    dif.check_and_create_target_table(spark, {"url": "x"}, _tbl(post_creation_sql="  "), None,
                                      dif.init_sync_rec(_tbl()), None)
    assert spark.sql_queries == []


# ---------------------------------------------------------------- 3.4 / U6: audit_columns validation

def test_u6_standard_two_column_config_passes():
    assert dif.validate_audit_columns(AUDIT) == ""


@pytest.mark.parametrize("value, message", [
    (None, "audit_columns is empty"),
    ("", "audit_columns is empty"),
    ("   ", "audit_columns is empty"),
    ("[]", "must be a non-empty JSON list"),
    ("{}", "must be a non-empty JSON list"),
    ('{"tgt_column": "x", "dml_action": "insert"}', "must be a non-empty JSON list"),
    ("[{not json", "is not valid JSON"),
    ('["zdtim_created_utc"]', "entry 1 is not a JSON object"),
    ('[{"dml_action": "insert"}]', "entry 1 has no 'tgt_column'"),
    ('[{"tgt_column": "a", "dml_action": "insert"}, {"tgt_column": "b"}]', "entry 2 has no 'dml_action'"),
    ('[{"tgt_column": "  ", "dml_action": "insert"}]', "entry 1 has no 'tgt_column'"),
])
def test_u6_invalid_audit_columns_rejected(value, message):
    assert message in dif.validate_audit_columns(value)


def test_3_4_invalid_audit_columns_fails_run_before_any_table(monkeypatch, tmp_path):
    attempted = []
    real_setup = dif.setup_logging
    monkeypatch.setattr(dif, "get_source_system_option", lambda scope: {"url": "x"})
    monkeypatch.setattr(dif, "source_system_init", lambda *a: [_tbl(audit_columns=None), _tbl(target_table="t2", audit_columns=None)])
    monkeypatch.setattr(dif, "setup_logging",
                        lambda logtype, prefix, log_dir, fq: real_setup(logtype, f"{prefix}_{tmp_path.name}",
                                                                        str(tmp_path), str(tmp_path / "run.log")))
    monkeypatch.setattr(dif, "upload_logfile_to_s3", lambda *a, **k: None)
    monkeypatch.setattr(dif, "load_data_from_source_system", lambda *a, **k: attempted.append(a[2].target_table) or True)
    assert dif.sync_sap_data_to_raw(None, "c.s", "saphana", "s4p", "ACCT", "IntraDaily") is False
    assert attempted == []
    log = (tmp_path / "run.log").read_text(encoding="utf-8")
    assert "Invalid source_system.audit_columns for SourceSystem s4p: audit_columns is empty" in log


def test_3_4_df_audit_built_with_explicit_schema(monkeypatch):
    spark = _Spark()
    monkeypatch.setattr(dif, "load_source_table_columns", lambda *a, **k: _FakeFrame())
    monkeypatch.setattr(dif, "check_and_create_target_table", lambda *a, **k: "Yes")
    monkeypatch.setattr(dif, "load_target_table_columns", lambda *a, **k: _FakeFrame())
    monkeypatch.setattr(dif, "build_column_map", lambda *a, **k: None)     # stop after the audit join
    sync_rec = dif.init_sync_rec(_tbl())
    assert dif.load_data_from_source_system(spark, {"url": "x"}, _tbl(), sync_rec, None) is False
    assert spark.created == [([("zdtim_created_utc", "insert"), ("zdtim_updated_utc", "insert,update")],
                              "tgt_column string, dml_action string")]
    assert sync_rec["error"] == "Failed at step: build column map"

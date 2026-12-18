"""
Unit tests for fix-plan item 5.19 (owner, 2026-12-18):
  - a new table whose computed columns, audit columns or post_creation_sql fail is dropped (it is empty) and the
    table fails, so the next run creates it again from scratch; comments, tags and properties stay log-and-continue
  - de-dup fails the table, instead of skipping, when a table with a primary key has no insert audit column
Run: uv run --no-project --with pytest --with pandas pytest tests/unit -q
"""
import json
import logging
from types import SimpleNamespace

import dataIngestionFramework as dif

AUDIT = json.dumps([
    {"dml_action": "insert", "tgt_column": "zdtim_created_utc", "tgt_column_type": "timestamp",
     "tgt_column_nullability": "not null", "tgt_column_default": "current_timestamp()"},
])
COMPUTED = json.dumps([{"tgt_column": "K_X", "tgt_column_type": "string", "src_column_expression": "(src.K||src.X)"}])


class _Spark:
    """spark.sql records queries; raises for any query containing one of the `fail` fragments."""

    def __init__(self, fail=()):
        self.fail = fail
        self.queries = []

    def sql(self, query, args=None):
        self.queries.append(" ".join(query.split()))
        if any(f in query for f in self.fail):
            raise RuntimeError(f"[TEST_FAILURE] {query[:40]}")
        return SimpleNamespace(collect=lambda: [], first=lambda: None, head=lambda n=1: [])


def _tbl(**extra):
    base = dict(source_system="s4p", source_schema="S", source_table="T", target_catalog="c", target_schema="s",
                target_table="t1", computed_column=COMPUTED, audit_columns=AUDIT, timestamp_expression=None,
                timestamp_query=None, post_creation_sql="alter table c.s.t1 add primary key (K)",
                target_table_exists_query="exists {target_catalog}.{target_schema}.{target_table}",
                target_table_pkey_exists_query="pkey {target_catalog}.{target_schema}.{target_table}")
    base.update(extra)
    return SimpleNamespace(**base)


def _patch(monkeypatch, exists=0, steps=None):
    steps = steps if steps is not None else []
    monkeypatch.setattr(dif, "target_object_exists",
                        lambda spark, q, lg=None: exists if q.startswith("exists") else 1)
    monkeypatch.setattr(dif, "create_target_table", lambda *a, **k: steps.append("create") or True)
    monkeypatch.setattr(dif, "add_target_table_comments", lambda *a, **k: steps.append("comments") or True)
    monkeypatch.setattr(dif, "add_target_table_column_tags", lambda *a, **k: steps.append("tags") or True)
    monkeypatch.setattr(dif, "write_timestamp_value", lambda *a, **k: steps.append("timestamps") or True)
    return steps


def _run(spark, tbl, lg=None):
    sync_rec = dif.init_sync_rec(tbl)
    return dif.check_and_create_target_table(spark, {"url": "x"}, tbl, None, sync_rec, lg), sync_rec


# ---------------------------------------------------------------- table setup

def test_5_19_complete_setup_creates_the_table(monkeypatch):
    steps = _patch(monkeypatch)
    spark = _Spark()
    result, sync_rec = _run(spark, _tbl())
    assert result == "Yes" and sync_rec["error"] is None
    assert not any(q.startswith("DROP TABLE") for q in spark.queries)
    assert "ALTER TABLE c.s.t1 ADD COLUMN K_X string;" in spark.queries
    assert "ALTER TABLE c.s.t1 ADD COLUMN zdtim_created_utc timestamp;" in spark.queries


def test_5_19_failed_computed_column_drops_the_new_table(monkeypatch, caplog):
    _patch(monkeypatch)
    spark = _Spark(fail=("ADD COLUMN K_X",))
    lg = logging.getLogger("t519a")
    with caplog.at_level(logging.ERROR, logger="t519a"):
        result, sync_rec = _run(spark, _tbl(), lg)
    assert result == "No"
    assert spark.queries[-1] == "DROP TABLE IF EXISTS c.s.t1"
    assert sync_rec["error"] == "check_and_create_target_table: adding the computed columns failed; new table c.s.t1 dropped"
    assert not any("zdtim_created_utc" in q for q in spark.queries)          # audit columns not attempted
    assert "Dropping the new, empty table" in caplog.text


def test_5_19_failed_audit_column_default_drops_the_new_table(monkeypatch):
    _patch(monkeypatch)
    spark = _Spark(fail=("SET DEFAULT current_timestamp()",))
    result, sync_rec = _run(spark, _tbl())
    assert result == "No" and spark.queries[-1] == "DROP TABLE IF EXISTS c.s.t1"
    assert "adding the audit columns failed" in sync_rec["error"]


def test_5_19_failed_audit_column_nullability_drops_the_new_table(monkeypatch):
    _patch(monkeypatch)
    spark = _Spark(fail=("SET not null",))
    result, sync_rec = _run(spark, _tbl())
    assert result == "No" and "adding the audit columns failed" in sync_rec["error"]


def test_5_19_failed_post_creation_sql_drops_the_new_table(monkeypatch):
    steps = _patch(monkeypatch)
    spark = _Spark(fail=("add primary key",))
    result, sync_rec = _run(spark, _tbl())
    assert result == "No" and spark.queries[-1] == "DROP TABLE IF EXISTS c.s.t1"
    assert "post_creation_sql failed" in sync_rec["error"]
    assert "timestamps" not in steps


def test_5_19_unexpected_error_after_creation_drops_the_new_table(monkeypatch):
    _patch(monkeypatch)
    monkeypatch.setattr(dif, "add_additional_columns", lambda *a, **k: (_ for _ in ()).throw(KeyError("boom")))
    spark = _Spark()
    result, sync_rec = _run(spark, _tbl())
    assert result == "No" and spark.queries[-1] == "DROP TABLE IF EXISTS c.s.t1"
    assert "unexpected error during table setup" in sync_rec["error"]


def test_5_19_failed_drop_is_logged(monkeypatch, caplog):
    _patch(monkeypatch)
    spark = _Spark(fail=("ADD COLUMN K_X", "DROP TABLE"))
    lg = logging.getLogger("t519b")
    with caplog.at_level(logging.ERROR, logger="t519b"):
        result, _ = _run(spark, _tbl(), lg)
    assert result == "No" and "Could not drop the new table c.s.t1" in caplog.text


def test_5_19_comments_and_tags_failures_stay_log_and_continue(monkeypatch):
    _patch(monkeypatch)
    monkeypatch.setattr(dif, "add_target_table_comments", lambda *a, **k: False)
    monkeypatch.setattr(dif, "add_target_table_column_tags", lambda *a, **k: False)
    result, _ = _run(_Spark(), _tbl())
    assert result == "Yes"


def test_5_19_existing_table_is_never_dropped(monkeypatch):
    steps = _patch(monkeypatch, exists=1)
    spark = _Spark(fail=("ADD COLUMN", "add primary key"))
    result, sync_rec = _run(spark, _tbl())
    assert result == "Yes" and sync_rec["error"] is None
    assert steps == [] and spark.queries == []                               # no creation steps, no DROP


def test_5_19_failed_create_table_drops_nothing(monkeypatch):
    _patch(monkeypatch)
    monkeypatch.setattr(dif, "create_target_table", lambda *a, **k: False)
    spark = _Spark()
    result, _ = _run(spark, _tbl())
    assert result == "No" and spark.queries == []


def test_5_19_add_additional_columns_reports_a_failed_alter():
    assert dif.add_additional_columns(_Spark(fail=("ADD COLUMN",)), _tbl(), "computed columns", None) is False
    assert dif.add_additional_columns(_Spark(), _tbl(), "computed columns", None) is True


# ---------------------------------------------------------------- de-dup without the insert audit column

def test_5_19_dedup_fails_when_a_keyed_table_has_no_insert_audit_column(monkeypatch, caplog):
    monkeypatch.setattr(dif, "get_tgt_pkey_column_names", lambda m: ["K"])
    monkeypatch.setattr(dif, "get_insert_timestamp_column", lambda m: "")
    spark = _Spark()
    sync_rec = {}
    lg = logging.getLogger("t519c")
    with caplog.at_level(logging.ERROR, logger="t519c"):
        assert dif.dedup_target_table(spark, _tbl(), None, lg, sync_rec) is False
    assert sync_rec["error"].startswith("dedup_target_table: no insert audit column in c.s.t1")
    assert "deduplication is not possible and the table fails" in caplog.text
    assert spark.queries == []


def test_5_19_dedup_without_primary_key_still_skips(monkeypatch):
    monkeypatch.setattr(dif, "get_tgt_pkey_column_names", lambda m: [])
    monkeypatch.setattr(dif, "get_insert_timestamp_column", lambda m: "")
    assert dif.dedup_target_table(_Spark(), _tbl(), None, None, {}) is True

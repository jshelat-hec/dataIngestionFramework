"""
Unit tests for fix-plan batch 1 (error reporting): items 1.1 to 1.6.
Run: uv run --with pytest --with pandas pytest tests/unit -q
"""
import json
import logging
from types import SimpleNamespace

import pytest

import dataIngestionFramework as dif
import _v4_helpers

PREFIX = "Datetime: 2026-12-16 10:00:00,000 | Level: INFO | Function: f | Line#: 1 | Message: "






# ---------------------------------------------------------------- U1: log segments (1.3)







# ---------------------------------------------------------------- U5: exec_query and logging (1.4, 1.6)

class _FailingSpark:
    def sql(self, query):
        raise ValueError(f"cannot run {query}")


class _OkSpark:
    def sql(self, query):
        return f"df:{query}"


def test_u5_exec_query_default_logs_and_returns_none(caplog):
    lg = logging.getLogger("u5_default")
    with caplog.at_level(logging.ERROR, logger="u5_default"):
        assert dif.exec_query(_FailingSpark(), {}, "select 1", lg) is None
    assert "cannot run select 1" in caplog.text


def test_u5_exec_query_raise_on_error_logs_and_raises(caplog):
    lg = logging.getLogger("u5_raise")
    with caplog.at_level(logging.ERROR, logger="u5_raise"):
        with pytest.raises(ValueError):
            dif.exec_query(_FailingSpark(), {}, "truncate table t", lg, raise_on_error=True)
    assert "truncate table t" in caplog.text


def test_u5_exec_query_success_unchanged():
    assert dif.exec_query(_OkSpark(), {}, "select 1", None, raise_on_error=True) == "df:select 1"


def test_u5_log_message_without_logger_prints(capsys):
    dif.log_message(None, "error", "hello")
    assert "hello" in capsys.readouterr().out


def test_u5_create_target_table_returns_false_when_create_fails():
    col = SimpleNamespace(src_column_name="MANDT", tgt_data_type="string", tgt_null_status="not null",
                          src_column_comment="Client")
    df_src = SimpleNamespace(collect=lambda: [col])
    tbl = SimpleNamespace(target_catalog="c", target_schema="s", target_table="t")
    assert dif.create_target_table(_FailingSpark(), tbl, df_src, None) is False


# ---------------------------------------------------------------- 1.5: summary and error for failed tables

def _tbl(name="t1", **extra):
    base = dict(source_system="s4p", source_schema="SAPHANADB", source_table=name.upper(),
                target_catalog="c", target_schema="s", target_table=name, computed_column=None,
                audit_columns='[{"tgt_column": "zdtim_created_utc", "dml_action": "insert"}]',  # valid since 3.4
                s3bucket_log_path=None)
    base.update(extra)
    return SimpleNamespace(**base)


def test_1_5_load_data_failure_sets_error_and_logs_summary(monkeypatch, caplog):
    monkeypatch.setattr(dif, "load_source_table_columns", lambda *a, **k: None)
    lg = logging.getLogger("t15a")
    sync_rec = dif.init_sync_rec(_tbl())
    with caplog.at_level(logging.INFO, logger="t15a"):
        assert dif.load_data_from_source_system(None, {}, _tbl(), sync_rec, lg) is False
    assert sync_rec["error"] == "Failed at step: load source table columns"
    assert "Sync Summary:" in caplog.text


def test_1_5_load_data_exception_is_logged_with_step(monkeypatch, caplog):
    def boom(*a, **k):
        raise RuntimeError("metadata query failed")
    monkeypatch.setattr(dif, "load_source_table_columns", boom)
    lg = logging.getLogger("t15b")
    sync_rec = dif.init_sync_rec(_tbl())
    with caplog.at_level(logging.INFO, logger="t15b"):
        assert dif.load_data_from_source_system(None, {}, _tbl(), sync_rec, lg) is False
    assert sync_rec["error"] == "load source table columns: metadata query failed"
    assert "Step: load source table columns" in caplog.text


# ---------------------------------------------------------------- U4 / 1.1 / 1.2: sync_sap_data_to_raw

def _patch_run(monkeypatch, tmp_path, tables, failing=()):
    """Run sync_sap_data_to_raw with stubbed I/O; returns the list of tables attempted."""
    attempted = []
    real_setup = dif.setup_logging
    monkeypatch.setattr(dif, "get_source_system_option", lambda scope: {"url": "x"})
    monkeypatch.setattr(dif, "source_system_init", lambda *a: tables)
    monkeypatch.setattr(dif, "setup_logging", _v4_helpers.logging_with_file(real_setup, tmp_path))
    monkeypatch.setattr(dif, "vacuum_and_optimize", lambda *a, **k: True)

    def fake_load(spark, jdbc, tbl, sync_rec, lg):
        attempted.append(tbl.target_table)
        ok = tbl.target_table not in failing
        if not ok:
            sync_rec["error"] = "sync table data: simulated failure"
        lg.log(logging.INFO if ok else logging.ERROR, "Sync Summary: " + json.dumps(sync_rec, sort_keys=True, default=str))
        return ok
    monkeypatch.setattr(dif, "load_data_from_source_system", fake_load)
    return attempted


def test_1_1_all_tables_ok_returns_true(monkeypatch, tmp_path):
    attempted = _patch_run(monkeypatch, tmp_path, [_tbl("t1"), _tbl("t2")])
    assert dif.sync_sap_data_to_raw(None, "c.s", "saphana", "s4p", "MISC", "IntraDaily") is True
    assert attempted == ["t1", "t2"]


def test_1_1_failed_table_returns_false_after_all_tables(monkeypatch, tmp_path, capsys):
    attempted = _patch_run(monkeypatch, tmp_path, [_tbl("t1"), _tbl("t2"), _tbl("t3")], failing={"t2"})
    assert dif.sync_sap_data_to_raw(None, "c.s", "saphana", "s4p", "MISC", "IntraDaily") is False
    assert attempted == ["t1", "t2", "t3"]                      # remaining tables still run
    out = capsys.readouterr().out
    assert "c.s.t3" in out                                      # table after the failure is in the summary (1.3)
    assert "failed" in out and "simulated failure" in out
    assert "Failed tables: c.s.t2" in (tmp_path / "run.log").read_text(encoding="utf-8")


def test_1_1_invalid_computed_column_counts_as_failed(monkeypatch, tmp_path, capsys):
    attempted = _patch_run(monkeypatch, tmp_path, [_tbl("t1", computed_column="{not json"), _tbl("t2")])
    assert dif.sync_sap_data_to_raw(None, "c.s", "saphana", "s4p", "MISC", "IntraDaily") is False
    assert attempted == ["t2"]
    assert "Invalid computed_column JSON" in capsys.readouterr().out


def test_1_2_no_tables_returns_false_without_attribute_error(monkeypatch):
    monkeypatch.setattr(dif, "get_source_system_option", lambda scope: {"url": "x"})
    monkeypatch.setattr(dif, "source_system_init", lambda *a: [])
    assert dif.sync_sap_data_to_raw(None, "c.s", "saphana", "s4p", "NONE", "IntraDaily") is False


def test_1_2_missing_secret_returns_false_without_attribute_error(monkeypatch, capsys):
    def no_secret(scope):
        raise RuntimeError(f"Secret does not exist with scope: {scope}")
    monkeypatch.setattr(dif, "get_source_system_option", no_secret)
    assert dif.sync_sap_data_to_raw(None, "c.s", "saphana", "nosuch", "MISC", "IntraDaily") is False
    assert "Secret does not exist" in capsys.readouterr().out

"""
Unit tests for version 4 item 4.6, the per-table de-dup scope (version4/version4_fix_plan.md, decision L15).
Run: uv run --no-project --with pytest --with pandas pytest tests/unit_v4 -q
"""
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

import dataIngestionFramework as dif

VERSION4 = Path(__file__).resolve().parent.parent.parent / "version4"
START = datetime(2026, 12, 21, 20, 51, 19, tzinfo=timezone.utc)


class _Result:
    def __init__(self, rows):
        self._rows = rows

    def first(self):
        return self._rows[0] if self._rows else None


class _Spark:
    def __init__(self, last_start_micros=None, fail=False):
        self.last, self.fail, self.queries = last_start_micros, fail, []

    def sql(self, query, args=None):
        self.queries.append((" ".join(query.split()), args))
        if self.fail:
            raise RuntimeError("[TABLE_OR_VIEW_NOT_FOUND] no log table")
        return _Result([(self.last,)])


def _cfg(scope=None, **extra):
    base = dict(target_catalog="c", target_schema="s", target_table="pra_acct_doc", dedup_scope=scope)
    base.update(extra)
    return SimpleNamespace(**base)


def _micros(ts):
    return int(ts.timestamp() * 1_000_000)


# ---------------------------------------------------------------- config value

@pytest.mark.parametrize("value, expected", [(None, "table"), ("", "table"), ("  ", "table"), ("table", "table"),
                                             ("TABLE", "table"), ("incremental", "incremental"),
                                             (" Incremental ", "incremental")])
def test_4_6_scope_values(value, expected):
    sync_rec = {"warnings": []}
    assert dif.get_dedup_scope(_cfg(value), sync_rec) == expected
    assert sync_rec["warnings"] == []


def test_4_6_config_row_without_the_column_is_table():
    assert dif.get_dedup_scope(SimpleNamespace(target_catalog="c", target_schema="s", target_table="t")) == "table"


def test_4_6_invalid_scope_is_a_warning_and_whole_table():
    sync_rec = {"warnings": []}
    assert dif.get_dedup_scope(_cfg("keys_only"), sync_rec) == "table"
    assert sync_rec["warnings"] == ["dedup_scope 'keys_only' for c.s.pra_acct_doc is not valid (table or incremental); "
                                    "the whole table is de-duplicated."]


# ---------------------------------------------------------------- last completed sync

def test_4_6_last_dedup_start_query_and_value():
    spark = _Spark(_micros(START))
    assert dif.get_last_dedup_start(spark, "c.s.log", "c", "s", "pra_acct_doc") == START
    query, args = spark.queries[0]
    assert query == ("SELECT unix_micros(max(table_start_utc)) FROM c.s.log WHERE record_type = 'table' "
                     "AND target_catalog = :target_catalog AND target_schema = :target_schema "
                     "AND target_table = :target_table AND sync_status = 'completed'")
    assert args == {"target_catalog": "c", "target_schema": "s", "target_table": "pra_acct_doc"}


def test_4_6_last_dedup_start_none_cases():
    assert dif.get_last_dedup_start(_Spark(_micros(START)), None, "c", "s", "t") is None      # no log table
    assert dif.get_last_dedup_start(_Spark(None), "c.s.log", "c", "s", "t") is None          # no completed record
    assert dif.get_last_dedup_start(_Spark(fail=True), "c.s.log", "c", "s", "t") is None     # read failed


# ---------------------------------------------------------------- scope decision

def _rec():
    return dif.init_sync_rec(SimpleNamespace(source_system="s4p", source_schema="S", source_table="T",
                                             target_catalog="c", target_schema="s", target_table="pra_acct_doc"))


def test_4_6_incremental_uses_last_completed_start_minus_margin(caplog):
    sync_rec = _rec()
    lg = logging.getLogger("v4_46a")
    with caplog.at_level(logging.INFO, logger="v4_46a"):
        dif.set_dedup_scope(_Spark(_micros(START)), _cfg("incremental"), sync_rec, "c.s.log", lg)
    assert sync_rec["dedup_scope"] == "incremental"
    assert sync_rec["dedup_since_utc"] == START - timedelta(minutes=60)
    assert "keys with a row inserted since 2026-12-21T19:51:19+00:00" in caplog.text


@pytest.mark.parametrize("spark, log_table", [(_Spark(None), "c.s.log"), (_Spark(fail=True), "c.s.log"),
                                              (_Spark(_micros(START)), None)])
def test_4_6_incremental_without_a_completed_record_is_whole_table(spark, log_table, caplog):
    sync_rec = _rec()
    lg = logging.getLogger("v4_46b")
    with caplog.at_level(logging.INFO, logger="v4_46b"):
        dif.set_dedup_scope(spark, _cfg("incremental"), sync_rec, log_table, lg)
    assert (sync_rec["dedup_scope"], sync_rec["dedup_since_utc"]) == ("table", None)
    assert "the whole table is de-duplicated this time" in caplog.text


def test_4_6_table_scope_reads_no_log():
    spark = _Spark(_micros(START))
    sync_rec = _rec()
    dif.set_dedup_scope(spark, _cfg(None), sync_rec, "c.s.log")
    assert (sync_rec["dedup_scope"], sync_rec["dedup_since_utc"], spark.queries) == ("table", None, [])


# ---------------------------------------------------------------- queries

PK = ["MANDT", "/PRA/DOC_NO"]
TS = "`zdtim_created_utc`"


def test_4_6_whole_table_queries_unchanged():
    assert dif.build_dedup_queries("c.s.t", "v", PK, TS) == dif.build_dedup_queries("c.s.t", "v", PK, TS, None)
    assert "EXISTS" not in dif.build_dedup_queries("c.s.t", "v", PK, TS)["view"]


def test_4_6_incremental_filter_on_the_key_in_view_and_stats():
    q = dif.build_dedup_queries("c.s.t", "v", PK, TS, 1797884479000000)
    expected = ("WHERE EXISTS ( SELECT 1 FROM c.s.t AS new WHERE new.`zdtim_created_utc` >= timestamp_micros(1797884479000000) "
                "AND tgt.`MANDT` = new.`MANDT` AND tgt.`/PRA/DOC_NO` = new.`/PRA/DOC_NO` )")
    for name in ("view", "stats"):
        assert expected in " ".join(q[name].split()), name
    assert "EXISTS" not in q["merge"]                                    # MERGE uses the (filtered) view
    assert "unix_micros(" not in q["view"]                               # bare column: Delta can skip files
    for name in ("view", "stats"):                                       # RELY key: never GROUP BY/DISTINCT (D9)
        text = q[name].upper()
        assert "GROUP BY" not in text and "DISTINCT" not in text


def test_4_6_dedup_target_table_passes_the_cutoff(monkeypatch):
    seen = []
    monkeypatch.setattr(dif, "get_tgt_pkey_column_names", lambda m: PK)
    monkeypatch.setattr(dif, "get_insert_timestamp_column", lambda m: TS)

    def build(table, view, pk, ts, since=None):
        seen.append(since)
        raise RuntimeError("stop after building")
    monkeypatch.setattr(dif, "build_dedup_queries", build)
    tbl = SimpleNamespace(target_catalog="c", target_schema="s", target_table="t")
    since = START - timedelta(minutes=60)
    dif.dedup_target_table(None, tbl, None, None, {"dedup_since_utc": since})
    dif.dedup_target_table(None, tbl, None, None, {"dedup_since_utc": None})
    assert seen == [_micros(since), None]


# ---------------------------------------------------------------- run order and DDL

def test_4_6_scope_is_set_before_the_load_and_recorded(monkeypatch):
    events, written = [], []
    monkeypatch.setattr(dif, "get_run_context", lambda spark: {"job_id": None, "job_run_id": None, "task_run_id": None,
                                                               "run_by": None})
    monkeypatch.setattr(dif, "get_dif_logs_table_name", lambda *a, **k: "c.s.log")
    monkeypatch.setattr(dif, "get_source_system_option", lambda scope: {"url": "x"})
    cfg = SimpleNamespace(source_type="saphana", source_system="s4p", source_schema="S", source_table="T",
                          target_catalog="c", target_schema="s", target_table="t1", computed_column=None,
                          audit_columns='[{"tgt_column": "zdtim_created_utc", "dml_action": "insert"}]',
                          sync_order=1, data_sync_category="PRA", data_sync_frequency="IntraDaily",
                          timestamp_adjustment_minutes=1, liquid_cluster_expression=None, dedup_scope="incremental")
    monkeypatch.setattr(dif, "source_system_init", lambda *a: [cfg])
    monkeypatch.setattr(dif, "get_last_dedup_start", lambda *a, **k: events.append("lookup") or START)

    def load(spark, jdbc, tbl, sync_rec, lg):
        events.append(("load", sync_rec["dedup_since_utc"]))
        return True
    monkeypatch.setattr(dif, "load_data_from_source_system", load)
    monkeypatch.setattr(dif, "vacuum_and_optimize", lambda *a, **k: True)
    monkeypatch.setattr(dif, "describe_clustering", lambda *a, **k: "AUTO")
    monkeypatch.setattr(dif, "write_log_records", lambda spark, table, records, lg=None: written.extend(records) or True)
    monkeypatch.setattr(dif, "delete_old_log_records", lambda *a, **k: True)
    assert dif.sync_sap_data_to_raw(None, "c.s", "saphana", "s4p", "PRA", "IntraDaily") is True
    assert events == ["lookup", ("load", START - timedelta(minutes=60))]
    assert (written[0]["dedup_scope"], written[0]["dedup_since_utc"]) == ("incremental", START - timedelta(minutes=60))


def test_4_6_source_table_ddl_has_the_column():
    ddl = (VERSION4 / "tbl_saphana_source_table.sql").read_text(encoding="utf-8")
    assert "dedup_scope STRING" in ddl and "incremental" in ddl

"""
Unit tests for fix-plan items 2.1 (de-dup, D3), 3.2 (liquid clustering, D6), 3.3 (partitioning, D4)
and 4.3 (housekeeping after the load, D7).
The SQL itself is checked against real Delta tables in Dev (tests/dev/test_batch2_dedup_cluster.py).
Run: uv run --no-project --with pytest --with pandas pytest tests/unit -q
"""
import json
import logging
from types import SimpleNamespace

import pytest

import dataIngestionFramework as dif


# ---------------------------------------------------------------- fakes

class _Result:
    def __init__(self, rows):
        self._rows = rows

    def first(self):
        return self._rows[0] if self._rows else None

    def collect(self):
        return self._rows

    def head(self, n=1):
        return self._rows[:n]


class _Row(dict):
    """Row stand-in: supports row["x"], row[0] and row.asDict()."""
    def __getitem__(self, key):
        if isinstance(key, int):
            return list(self.values())[key]
        return dict.__getitem__(self, key)

    def asDict(self):
        return dict(self)


class _FakeSpark:
    """Records queries; answers by the first matching prefix in `responses` (value or exception)."""
    def __init__(self, responses=None):
        self.queries = []
        self.responses = responses or {}

    def sql(self, query):
        q = " ".join(query.split())
        self.queries.append(q)
        for prefix, answer in self.responses.items():
            if q.upper().startswith(prefix.upper()):
                if isinstance(answer, Exception):
                    raise answer
                return _Result(answer)
        return _Result([])


def _tbl(**extra):
    base = dict(target_catalog="c", target_schema="s", target_table="t1", liquid_cluster_expression=None,
                target_table_exists_query="select 1 from x where t = '{target_table}'")
    base.update(extra)
    return SimpleNamespace(**base)


# ---------------------------------------------------------------- 3.2 / D6: liquid clustering

@pytest.mark.parametrize("value, expected", [
    (None, ("none", [])), ("", ("none", [])), ("   ", ("none", [])),
    ("_AUTO_", ("auto", [])), (" _auto_ ", ("auto", [])),
    ("MANDT, STSMA,ESTAT", ("columns", ["MANDT", "STSMA", "ESTAT"])),
    ("`/PRA/DOC_NO`, `MANDT`", ("columns", ["/PRA/DOC_NO", "MANDT"])),
    ("_ATUO_", ("columns", ["_ATUO_"])),          # a typo is a column name; ALTER fails and is logged (item 3.5)
])
def test_3_2_parse_liquid_cluster_expression(value, expected):
    assert dif.parse_liquid_cluster_expression(value) == expected


def _detail(auto, columns):
    return {"DESCRIBE DETAIL": [_Row(clusterByAuto=auto, clusteringColumns=columns)]}


def _alters(spark):
    return [q for q in spark.queries if q.upper().startswith("ALTER TABLE")]


def test_3_2_auto_runs_cluster_by_auto_without_parentheses():
    spark = _FakeSpark(_detail(False, []))
    assert dif.sync_liquid_cluster(spark, _tbl(liquid_cluster_expression="_AUTO_"), None, None) is True
    assert _alters(spark) == ["ALTER TABLE c.s.t1 CLUSTER BY AUTO"]


def test_3_2_auto_already_on_makes_no_change():
    spark = _FakeSpark(_detail(True, []))
    assert dif.sync_liquid_cluster(spark, _tbl(liquid_cluster_expression="_AUTO_"), None, None) is True
    assert _alters(spark) == []


def test_3_2_columns_mismatch_alters_with_quoted_columns():
    spark = _FakeSpark(_detail(False, ["MANDT"]))
    tbl = _tbl(liquid_cluster_expression="MANDT, /PRA/DOC_NO")
    assert dif.sync_liquid_cluster(spark, tbl, None, None) is True
    assert _alters(spark) == ["ALTER TABLE c.s.t1 CLUSTER BY (`MANDT`, `/PRA/DOC_NO`)"]


def test_3_2_columns_match_case_insensitive_makes_no_change():
    spark = _FakeSpark(_detail("false", '["mandt","stsma"]'))     # string forms as some clients return them
    assert dif.sync_liquid_cluster(spark, _tbl(liquid_cluster_expression="MANDT, STSMA"), None, None) is True
    assert _alters(spark) == []


def test_3_2_quoted_names_from_describe_detail_match_config():
    # Dev run 827542081974558: DESCRIBE DETAIL returns ["MANDT","`/PRA/DOC_NO`"] for a special-character column
    spark = _FakeSpark(_detail("false", ["MANDT", "`/PRA/DOC_NO`"]))
    assert dif.get_table_clustering(spark, "c.s.t1") == (False, ["MANDT", "/PRA/DOC_NO"])
    assert dif.sync_liquid_cluster(spark, _tbl(liquid_cluster_expression="MANDT, /PRA/DOC_NO"), None, None) is True
    assert _alters(spark) == []


def test_3_2_columns_when_table_is_auto_alters():
    spark = _FakeSpark(_detail(True, []))
    assert dif.sync_liquid_cluster(spark, _tbl(liquid_cluster_expression="MANDT"), None, None) is True
    assert _alters(spark) == ["ALTER TABLE c.s.t1 CLUSTER BY (`MANDT`)"]


@pytest.mark.parametrize("value", [None, "", "   "])
def test_3_2_no_expression_switches_to_cluster_by_auto(value):
    # D6 (owner, 2026-12-16): tables without an expression use automatic clustering
    spark = _FakeSpark(_detail(False, []))
    assert dif.sync_liquid_cluster(spark, _tbl(liquid_cluster_expression=value), None, None) is True
    assert _alters(spark) == ["ALTER TABLE c.s.t1 CLUSTER BY AUTO"]     # no CLUSTER BY NONE first


def test_3_2_no_expression_replaces_explicit_keys_with_auto():
    spark = _FakeSpark(_detail(False, ["MANDT"]))
    assert dif.sync_liquid_cluster(spark, _tbl(liquid_cluster_expression=None), None, None) is True
    assert _alters(spark) == ["ALTER TABLE c.s.t1 CLUSTER BY AUTO"]


def test_3_2_no_expression_auto_already_on_makes_no_change():
    spark = _FakeSpark(_detail(True, []))
    assert dif.sync_liquid_cluster(spark, _tbl(liquid_cluster_expression=None), None, None) is True
    assert _alters(spark) == []


def test_3_2_failed_alter_returns_false_and_logs(caplog):
    spark = _FakeSpark({**_detail(False, []), "ALTER TABLE": ValueError("DELTA_COLUMN_NOT_FOUND_IN_SCHEMA")})
    lg = logging.getLogger("t32")
    with caplog.at_level(logging.ERROR, logger="t32"):
        assert dif.sync_liquid_cluster(spark, _tbl(liquid_cluster_expression="_ATUO_"), None, lg) is False
    assert "DELTA_COLUMN_NOT_FOUND_IN_SCHEMA" in caplog.text


# ---------------------------------------------------------------- 2.1 / D3: de-dup SQL

def test_2_1_queries_keep_newest_copy_and_never_use_row_number():
    q = dif.build_dedup_queries("c.s.t1", "v", ["MANDT", "/PRA/DOC_NO"], "`zdtim_created_utc`", 1234)
    delete = " ".join(q["delete"].split())
    assert "tgt.`zdtim_created_utc` < dup.dif_max_ts" in delete          # only copies older than the newest
    assert "dup.dif_copies > 1" in delete
    assert "tgt.`MANDT` = dup.`MANDT` AND tgt.`/PRA/DOC_NO` = dup.`/PRA/DOC_NO`" in delete
    view = " ".join(q["view"].split())
    assert "max(tgt.`zdtim_created_utc`) OVER (PARTITION BY tgt.`MANDT`, tgt.`/PRA/DOC_NO`)" in view
    assert "ROW_NUMBER" not in view.upper()


def test_2_1_queries_limit_to_keys_loaded_in_this_run():
    view = " ".join(dif.build_dedup_queries("c.s.t1", "v", ["K"], "`ts`", 1700000000000000)["view"].split())
    assert "unix_micros(new.`ts`) >= 1700000000000000" in view
    assert "tgt.`K` = new.`K`" in view


def test_2_1_queries_without_load_start_check_whole_table():
    view = dif.build_dedup_queries("c.s.t1", "v", ["K"], "`ts`", None)["view"]
    assert "unix_micros" not in view


def test_2_1_stats_counts_ties():
    stats = " ".join(dif.build_dedup_queries("c.s.t1", "v", ["K"], "`ts`", 1)["stats"].split())
    assert "count_if(dif_copies > 1 AND dif_row_ts < dif_max_ts) AS rows_to_delete" in stats
    assert "dif_row_ts = dif_max_ts GROUP BY `K` HAVING count(*) > 1" in stats


def _patch_dedup(monkeypatch, pk=("K",), ts="`ts`", metrics=None):
    monkeypatch.setattr(dif, "get_tgt_pkey_column_names", lambda m: list(pk))
    monkeypatch.setattr(dif, "get_insert_timestamp_column", lambda m: ts)
    monkeypatch.setattr(dif, "get_operation_metrics_on_target_table",
                        lambda *a, **k: dict(metrics or {"numDeletedRows": "3"}))


def test_2_1_dedup_deletes_and_records_counts(monkeypatch, caplog):
    _patch_dedup(monkeypatch)
    spark = _FakeSpark({"SELECT count_if": [_Row(rows_to_delete=3, tied_keys=1)]})
    sync_rec = {"records_inserted": 10, "load_start_utc_micros": 5}
    lg = logging.getLogger("t21a")
    with caplog.at_level(logging.INFO, logger="t21a"):
        assert dif.dedup_target_table(spark, _tbl(), None, lg, sync_rec) is True
    assert any(q.startswith("DELETE FROM c.s.t1") for q in spark.queries)
    assert sync_rec["dedup_rows_deleted"] == 3 and sync_rec["dedup_tied_keys"] == 1
    assert "1 key(s) have more than one copy" in caplog.text
    assert "Deduplication Metrics:" in caplog.text
    assert "dedup_time_in_minutes" in caplog.text


def test_2_1_dedup_nothing_to_delete_runs_no_delete(monkeypatch):
    _patch_dedup(monkeypatch)
    spark = _FakeSpark({"SELECT count_if": [_Row(rows_to_delete=0, tied_keys=0)]})
    sync_rec = {"records_inserted": 10, "load_start_utc_micros": 5}
    assert dif.dedup_target_table(spark, _tbl(), None, None, sync_rec) is True
    assert not any(q.startswith("DELETE") for q in spark.queries)
    assert sync_rec["dedup_rows_deleted"] == 0


def test_2_1_dedup_skipped_when_no_rows_loaded(monkeypatch):
    _patch_dedup(monkeypatch)
    spark = _FakeSpark()
    assert dif.dedup_target_table(spark, _tbl(), None, None, {"records_inserted": 0, "load_start_utc_micros": 5}) is True
    assert spark.queries == []


def test_2_1_dedup_without_primary_key_is_skipped(monkeypatch):
    _patch_dedup(monkeypatch, pk=())
    spark = _FakeSpark()
    assert dif.dedup_target_table(spark, _tbl(), None, None, {"records_inserted": 10}) is True
    assert spark.queries == []


def test_2_1_dedup_failure_returns_false(monkeypatch):
    _patch_dedup(monkeypatch)
    spark = _FakeSpark({"CREATE OR REPLACE TEMPORARY VIEW": RuntimeError("view failed")})
    assert dif.dedup_target_table(spark, _tbl(), None, None, {"records_inserted": 1, "load_start_utc_micros": 5}) is False


def test_2_1_view_name_is_a_valid_identifier(monkeypatch):
    _patch_dedup(monkeypatch)
    spark = _FakeSpark({"SELECT count_if": [_Row(rows_to_delete=0, tied_keys=0)]})
    dif.dedup_target_table(spark, _tbl(target_table="/pra/acc-doc"), None, None, {"records_inserted": 1})
    assert spark.queries[0].startswith("CREATE OR REPLACE TEMPORARY VIEW dif_dupkeys__pra_acc_doc AS")


# ---------------------------------------------------------------- 4.3 / D7: housekeeping

def test_4_3_vacuum_and_optimize_runs_full_only_for_explicit_columns():
    spark = _FakeSpark({"select 1": [_Row(x=1)]})
    assert dif.vacuum_and_optimize(spark, _tbl(liquid_cluster_expression="MANDT"), None) is True
    assert "OPTIMIZE c.s.t1 FULL" in spark.queries
    spark = _FakeSpark({"select 1": [_Row(x=1)]})
    assert dif.vacuum_and_optimize(spark, _tbl(liquid_cluster_expression="_auto_"), None) is True
    assert "OPTIMIZE c.s.t1" in spark.queries and "VACUUM c.s.t1 RETAIN 24 HOURS" in spark.queries


def test_4_3_housekeeping_failure_is_a_warning(caplog):
    spark = _FakeSpark({"select 1": [_Row(x=1)], "OPTIMIZE": RuntimeError("optimize failed")})
    lg = logging.getLogger("t43")
    with caplog.at_level(logging.INFO, logger="t43"):
        assert dif.vacuum_and_optimize(spark, _tbl(), lg) is False
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert warnings and "optimize failed" in warnings[0].getMessage()
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]
    assert "VACUUM for c.s.t1 completed" in caplog.text          # VACUUM still runs


def _run(monkeypatch, tmp_path, tables, failing=(), housekeeping_ok=True):
    events = []
    real_setup = dif.setup_logging
    monkeypatch.setattr(dif, "get_source_system_option", lambda scope: {"url": "x"})
    monkeypatch.setattr(dif, "source_system_init", lambda *a: tables)
    monkeypatch.setattr(dif, "setup_logging",
                        lambda logtype, prefix, log_dir, fq: real_setup(logtype, f"{prefix}_{tmp_path.name}",
                                                                        str(tmp_path), str(tmp_path / "run.log")))
    monkeypatch.setattr(dif, "upload_logfile_to_s3", lambda *a, **k: None)

    def fake_load(spark, jdbc, tbl, sync_rec, lg):
        events.append(("load", tbl.target_table))
        return tbl.target_table not in failing

    def fake_housekeeping(spark, tbl, lg):
        events.append(("housekeeping", tbl.target_table))
        return housekeeping_ok
    monkeypatch.setattr(dif, "load_data_from_source_system", fake_load)
    monkeypatch.setattr(dif, "vacuum_and_optimize", fake_housekeeping)
    return events


def _tables(*names):
    return [SimpleNamespace(source_system="s4p", source_schema="SAPHANADB", source_table=n.upper(),
                            target_catalog="c", target_schema="s", target_table=n, computed_column=None,
                            audit_columns="[]", s3bucket_log_path=None) for n in names]


def test_4_3_housekeeping_runs_after_load_only_on_success(monkeypatch, tmp_path):
    events = _run(monkeypatch, tmp_path, _tables("t1", "t2"), failing={"t2"})
    assert dif.sync_sap_data_to_raw(None, "c.s", "saphana", "s4p", "MISC", "IntraDaily") is False
    assert events == [("load", "t1"), ("housekeeping", "t1"), ("load", "t2")]


def test_4_3_housekeeping_failure_does_not_fail_table(monkeypatch, tmp_path):
    _run(monkeypatch, tmp_path, _tables("t1"), housekeeping_ok=False)
    assert dif.sync_sap_data_to_raw(None, "c.s", "saphana", "s4p", "MISC", "IntraDaily") is True
    log = (tmp_path / "run.log").read_text(encoding="utf-8")
    assert "Housekeeping (OPTIMIZE/VACUUM) did not complete for table: c.s.t1" in log
    assert log.index("Housekeeping (OPTIMIZE/VACUUM)") < log.index("Sync completed for table: c.s.t1")

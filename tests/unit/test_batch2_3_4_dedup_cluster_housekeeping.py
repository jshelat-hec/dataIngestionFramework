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


class _Type:
    def __init__(self, name):
        self._name = name

    def typeName(self):
        return self._name


class _Schema:
    def __init__(self, columns):
        self.fields = [SimpleNamespace(name=n, dataType=_Type(t)) for n, t in columns.items()]


# columns of the fake target table, read by spark.table(...).schema (validate_cluster_columns, fix plan 3.5)
_COLUMNS = {"MANDT": "string", "STSMA": "string", "ESTAT": "string", "/PRA/DOC_NO": "string"}


class _FakeSpark:
    """Records queries; answers by the first matching prefix in `responses` (value or exception)."""
    def __init__(self, responses=None, columns=None):
        self.queries = []
        self.responses = responses or {}
        self.columns = _COLUMNS if columns is None else columns

    def table(self, name):
        return SimpleNamespace(schema=_Schema(self.columns))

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
    ("_ATUO_", ("columns", ["_ATUO_"])),          # a typo is a column name; validate_cluster_columns rejects it (item 3.5)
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
    # a valid column list that Databricks still rejects (since item 3.5, typos never reach the ALTER)
    spark = _FakeSpark({**_detail(False, []), "ALTER TABLE": ValueError("DELTA_CLUSTERING_COLUMN_MISSING_STATS")})
    lg = logging.getLogger("t32")
    with caplog.at_level(logging.ERROR, logger="t32"):
        assert dif.sync_liquid_cluster(spark, _tbl(liquid_cluster_expression="MANDT"), None, lg) is False
    assert "DELTA_CLUSTERING_COLUMN_MISSING_STATS" in caplog.text


# ---------------------------------------------------------------- 2.1 / D3: de-dup SQL

STATS = "SELECT count_if(dif_rn > 1"              # prefix of the de-dup count query (2.6)


def test_2_1_queries_keep_newest_copy():
    q = dif.build_dedup_queries("c.s.t1", "v", ["MANDT", "/PRA/DOC_NO"], "`zdtim_created_utc`")
    merge = " ".join(q["merge"].split())
    assert "tgt.`zdtim_created_utc` < dup.dif_max_ts" in merge           # only copies older than the newest
    assert "tgt.`MANDT` = dup.`MANDT` AND tgt.`/PRA/DOC_NO` = dup.`/PRA/DOC_NO`" in merge
    view = " ".join(q["view"].split())
    assert ("row_number() OVER (PARTITION BY tgt.`MANDT`, tgt.`/PRA/DOC_NO` ORDER BY tgt.`zdtim_created_utc` DESC) "
            "AS dif_rn") in view
    assert "max(tgt.`zdtim_created_utc`) OVER (PARTITION BY tgt.`MANDT`, tgt.`/PRA/DOC_NO`) AS dif_max_ts" in view
    assert view.endswith("WHERE dif_rn = 2")                                # one source row per duplicate key


def test_2_6_no_group_by_or_distinct_on_the_key():
    # RELY primary keys: Databricks drops "GROUP BY <key> HAVING count(*) > 1" and turns count(DISTINCT <key>)
    # into count(*) (Dev bseg, 2026-12-18); the de-dup must use window functions only
    q = dif.build_dedup_queries("c.s.t1", "v", ["MANDT", "BELNR"], "`zdtim_created_utc`")
    for name, text in q.items():
        upper = " ".join(text.split()).upper()
        assert "GROUP BY" not in upper and "DISTINCT" not in upper and "HAVING" not in upper, name


def test_2_5_view_covers_the_whole_table():
    # fix plan 2.5 (owner, 2026-12-17): every row of the table is checked, as in version 2
    q = dif.build_dedup_queries("c.s.t1", "v", ["K"], "`ts`")
    view = " ".join(q["view"].split())
    stats = " ".join(q["stats"].split())
    for text in (view, stats):
        inner = text[text.index("FROM ("):]
        assert "FROM c.s.t1 AS tgt )" in inner                           # no filter on the table rows
    assert "unix_micros" not in view + stats and "new." not in view + stats


def test_2_6_merge_deletes_older_copies_and_compares_only_key_and_timestamp():
    # 2.6: MERGE ... WHEN MATCHED THEN DELETE (open-source Delta rejects subqueries in DELETE); no cluster columns
    q = dif.build_dedup_queries("c.s.t1", "v", ["MANDT", "BELNR"], "`zdtim_created_utc`")
    merge = " ".join(q["merge"].split())
    assert merge == ("MERGE INTO c.s.t1 AS tgt USING v AS dup ON tgt.`MANDT` = dup.`MANDT` AND tgt.`BELNR` = dup.`BELNR` "
                     "AND tgt.`zdtim_created_utc` < dup.dif_max_ts WHEN MATCHED THEN DELETE")
    assert "delete" not in q and "EXISTS" not in merge.upper()


def test_2_1_stats_counts_rows_to_delete_and_ties():
    stats = " ".join(dif.build_dedup_queries("c.s.t1", "v", ["K"], "`ts`")["stats"].split())
    assert stats.startswith("SELECT count_if(dif_rn > 1 AND dif_row_ts < dif_max_ts) AS rows_to_delete, "
                            "count_if(dif_rn = 2 AND dif_row_ts = dif_max_ts) AS tied_keys")
    assert "row_number() OVER (PARTITION BY tgt.`K` ORDER BY tgt.`ts` DESC) AS dif_rn" in stats


def _patch_dedup(monkeypatch, pk=("K",), ts="`ts`", metrics=None, calls=None):
    monkeypatch.setattr(dif, "get_tgt_pkey_column_names", lambda m: list(pk))
    monkeypatch.setattr(dif, "get_insert_timestamp_column", lambda m: ts)

    def fake_metrics(spark, table, metric_filter=None, lg=None):
        if calls is not None:
            calls.append(metric_filter)
        return dict(metrics or {"numTargetRowsDeleted": "3", "numTargetRowsMatchedDeleted": "3"})
    monkeypatch.setattr(dif, "get_operation_metrics_on_target_table", fake_metrics)


def test_2_1_dedup_deletes_and_records_counts(monkeypatch, caplog):
    calls = []
    _patch_dedup(monkeypatch, calls=calls)
    spark = _FakeSpark({STATS: [_Row(rows_to_delete=3, tied_keys=1)]})
    sync_rec = {"records_inserted": 10}
    lg = logging.getLogger("t21a")
    with caplog.at_level(logging.INFO, logger="t21a"):
        assert dif.dedup_target_table(spark, _tbl(), None, lg, sync_rec) is True
    assert any(q.startswith("MERGE INTO c.s.t1 AS tgt") and q.endswith("WHEN MATCHED THEN DELETE") for q in spark.queries)
    assert not any(q.startswith("DELETE") for q in spark.queries)
    assert calls == ["MERGE"]                                   # 2.6: metrics of the MERGE commit
    assert sync_rec["dedup_rows_deleted"] == 3 and sync_rec["dedup_tied_keys"] == 1
    assert "1 key(s) have more than one copy" in caplog.text
    assert '"numTargetRowsDeleted": "3"' in caplog.text
    assert "dedup_time_in_minutes" in caplog.text


def test_2_6_dedup_rows_deleted_falls_back_to_the_count(monkeypatch):
    _patch_dedup(monkeypatch, metrics={"executionTimeMs": "10"})      # MERGE commit without the delete metric
    spark = _FakeSpark({STATS: [_Row(rows_to_delete=5, tied_keys=0)]})
    sync_rec = {}
    assert dif.dedup_target_table(spark, _tbl(), None, None, sync_rec) is True
    assert sync_rec["dedup_rows_deleted"] == 5


def test_2_6_parser_reads_merge_and_older_delete_metrics():
    patterns = {"sync_start": "Sync started for table:", "sync_end": "Sync completed for table:"}
    base = ("Sync started for table: c.s.t1\nDeduplication Metrics: {metrics}\n"
            "Sync completed for table: c.s.t1\n")
    new = dif.parse_sync_log_segment(base.format(metrics=json.dumps({"numTargetRowsDeleted": "7"})), patterns)
    old = dif.parse_sync_log_segment(base.format(metrics=json.dumps({"numDeletedRows": "4"})), patterns)
    assert new["Deduplicated Rows"] == "7" and old["Deduplicated Rows"] == "4"


def test_2_1_dedup_nothing_to_delete_runs_no_merge(monkeypatch):
    _patch_dedup(monkeypatch)
    spark = _FakeSpark({STATS: [_Row(rows_to_delete=0, tied_keys=0)]})
    sync_rec = {"records_inserted": 10}
    assert dif.dedup_target_table(spark, _tbl(), None, None, sync_rec) is True
    assert not any(q.startswith(("MERGE", "DELETE")) for q in spark.queries)
    assert sync_rec["dedup_rows_deleted"] == 0


def test_2_5_dedup_runs_when_no_rows_loaded(monkeypatch):
    # a run that loads nothing still removes duplicates left by an earlier failed de-dup
    _patch_dedup(monkeypatch)
    spark = _FakeSpark({STATS: [_Row(rows_to_delete=2, tied_keys=0)]})
    sync_rec = {"records_inserted": 0}
    assert dif.dedup_target_table(spark, _tbl(), None, None, sync_rec) is True
    assert spark.queries[0].startswith("CREATE OR REPLACE TEMPORARY VIEW")
    assert any(q.startswith("MERGE INTO c.s.t1") for q in spark.queries)
    assert sync_rec["dedup_rows_deleted"] == 3        # from the MERGE metrics


def test_2_5_load_start_no_longer_recorded():
    assert "load_start_utc_micros" not in dif.init_sync_rec(SimpleNamespace(
        source_system="s4p", source_schema="S", source_table="T", target_catalog="c", target_schema="s", target_table="t"))


def test_2_1_dedup_without_primary_key_is_skipped(monkeypatch):
    _patch_dedup(monkeypatch, pk=())
    spark = _FakeSpark()
    assert dif.dedup_target_table(spark, _tbl(), None, None, {"records_inserted": 10}) is True
    assert spark.queries == []


def test_2_1_dedup_failure_returns_false(monkeypatch):
    _patch_dedup(monkeypatch)
    spark = _FakeSpark({"CREATE OR REPLACE TEMPORARY VIEW": RuntimeError("view failed")})
    assert dif.dedup_target_table(spark, _tbl(), None, None, {"records_inserted": 1}) is False


def test_2_1_view_name_is_a_valid_identifier(monkeypatch):
    _patch_dedup(monkeypatch)
    spark = _FakeSpark({STATS: [_Row(rows_to_delete=0, tied_keys=0)]})
    dif.dedup_target_table(spark, _tbl(target_table="/pra/acc-doc"), None, None, {"records_inserted": 1})
    assert spark.queries[0].startswith("CREATE OR REPLACE TEMPORARY VIEW dif_dupkeys__pra_acc_doc AS")


# ---------------------------------------------------------------- 4.3 / D7: housekeeping

def _optimizes(spark):
    return [q for q in spark.queries if q.upper().startswith("OPTIMIZE")]


@pytest.mark.parametrize("expression", ["MANDT", "_auto_", None])
def test_4_1_plain_optimize_when_keys_unchanged(expression):
    # 4.1: explicit keys no longer mean FULL on every sync
    spark = _FakeSpark({"select 1": [_Row(x=1)]})
    sync_rec = {"cluster_keys_changed": False}
    assert dif.vacuum_and_optimize(spark, _tbl(liquid_cluster_expression=expression), None, sync_rec) is True
    assert _optimizes(spark) == ["OPTIMIZE c.s.t1"]
    assert "VACUUM c.s.t1" in spark.queries                 # 5.17: default retention (7 days), no RETAIN clause


def test_5_17_vacuum_uses_default_retention():
    spark = _FakeSpark({"select 1": [_Row(x=1)]})
    assert dif.vacuum_and_optimize(spark, _tbl(liquid_cluster_expression=None), None, {}) is True
    vacuums = [q for q in spark.queries if q.upper().startswith("VACUUM")]
    assert vacuums == ["VACUUM c.s.t1"]
    assert not any("RETAIN" in q.upper() for q in spark.queries)


def test_5_17_notebook_keeps_retention_duration_check():
    import os
    notebook = os.path.join(os.path.dirname(dif.__file__), "sap2databricks_raw_layer_main.py")
    # the notebook no longer turns off spark.databricks.delta.retentionDurationCheck.enabled
    assert "retentionDurationCheck" not in open(notebook, encoding="utf-8").read()


def test_4_1_full_optimize_when_keys_changed_in_this_sync(caplog):
    spark = _FakeSpark({"select 1": [_Row(x=1)]})
    lg = logging.getLogger("t41full")
    with caplog.at_level(logging.INFO, logger="t41full"):
        assert dif.vacuum_and_optimize(spark, _tbl(liquid_cluster_expression="MANDT"), lg,
                                       {"cluster_keys_changed": True}) is True
    assert _optimizes(spark) == ["OPTIMIZE c.s.t1 FULL"]
    assert "running OPTIMIZE FULL" in caplog.text
    assert "OPTIMIZE for c.s.t1 completed: optimize_time_in_minutes" in caplog.text   # log parser pattern unchanged


def test_4_1_no_sync_rec_means_plain_optimize():
    spark = _FakeSpark({"select 1": [_Row(x=1)]})
    assert dif.vacuum_and_optimize(spark, _tbl(liquid_cluster_expression="MANDT"), None) is True
    assert _optimizes(spark) == ["OPTIMIZE c.s.t1"]


def test_4_1_init_sync_rec_starts_unchanged():
    tbl = SimpleNamespace(source_system="s4p", source_schema="S", source_table="T", target_catalog="c",
                          target_schema="s", target_table="t1")
    assert dif.init_sync_rec(tbl)["cluster_keys_changed"] is False


def test_4_1_column_change_sets_flag():
    spark = _FakeSpark(_detail(False, ["MANDT"]))
    sync_rec = {"cluster_keys_changed": False}
    assert dif.sync_liquid_cluster(spark, _tbl(liquid_cluster_expression="MANDT, STSMA"), None, None, sync_rec) is True
    assert sync_rec["cluster_keys_changed"] is True


def test_4_1_auto_to_columns_sets_flag():
    spark = _FakeSpark(_detail(True, []))
    sync_rec = {"cluster_keys_changed": False}
    assert dif.sync_liquid_cluster(spark, _tbl(liquid_cluster_expression="MANDT"), None, None, sync_rec) is True
    assert sync_rec["cluster_keys_changed"] is True


@pytest.mark.parametrize("detail, expression", [
    (_detail(False, ["MANDT", "STSMA"]), "mandt, stsma"),    # keys already match: no ALTER
    (_detail(False, ["MANDT"]), "_AUTO_"),                   # switch to AUTO: plain OPTIMIZE is enough
    (_detail(False, []), None),                              # D6 no expression: AUTO
])
def test_4_1_flag_not_set_without_column_change(detail, expression):
    spark = _FakeSpark(detail)
    sync_rec = {"cluster_keys_changed": False}
    assert dif.sync_liquid_cluster(spark, _tbl(liquid_cluster_expression=expression), None, None, sync_rec) is True
    assert sync_rec["cluster_keys_changed"] is False


def test_4_1_failed_alter_does_not_set_flag():
    spark = _FakeSpark({**_detail(False, ["MANDT"]), "ALTER TABLE": ValueError("DELTA_COLUMN_NOT_FOUND_IN_SCHEMA")})
    sync_rec = {"cluster_keys_changed": False}
    assert dif.sync_liquid_cluster(spark, _tbl(liquid_cluster_expression="STSMA"), None, None, sync_rec) is False
    assert sync_rec["cluster_keys_changed"] is False


def test_4_3_housekeeping_failure_is_a_warning(caplog):
    spark = _FakeSpark({"select 1": [_Row(x=1)], "OPTIMIZE": RuntimeError("optimize failed")})
    lg = logging.getLogger("t43")
    with caplog.at_level(logging.INFO, logger="t43"):
        assert dif.vacuum_and_optimize(spark, _tbl(), lg) is False
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert warnings and "optimize failed" in warnings[0].getMessage()
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]
    assert "VACUUM for c.s.t1 completed" in caplog.text          # VACUUM still runs


class _Events(list):
    """Event list that also keeps the sync_rec each housekeeping call received."""
    def __init__(self):
        super().__init__()
        self.sync_recs = []


def _run(monkeypatch, tmp_path, tables, failing=(), housekeeping_ok=True, keys_changed=()):
    events = _Events()
    real_setup = dif.setup_logging
    monkeypatch.setattr(dif, "get_source_system_option", lambda scope: {"url": "x"})
    monkeypatch.setattr(dif, "source_system_init", lambda *a: tables)
    monkeypatch.setattr(dif, "setup_logging",
                        lambda logtype, prefix, log_dir, fq: real_setup(logtype, f"{prefix}_{tmp_path.name}",
                                                                        str(tmp_path), str(tmp_path / "run.log")))
    monkeypatch.setattr(dif, "upload_logfile_to_s3", lambda *a, **k: None)

    def fake_load(spark, jdbc, tbl, sync_rec, lg):
        events.append(("load", tbl.target_table))
        if tbl.target_table in keys_changed:
            sync_rec["cluster_keys_changed"] = True      # as sync_liquid_cluster does inside the load
        return tbl.target_table not in failing

    def fake_housekeeping(spark, tbl, lg, sync_rec=None):
        events.append(("housekeeping", tbl.target_table))
        events.sync_recs.append(sync_rec)
        return housekeeping_ok
    monkeypatch.setattr(dif, "load_data_from_source_system", fake_load)
    monkeypatch.setattr(dif, "vacuum_and_optimize", fake_housekeeping)
    return events


def _tables(*names):
    return [SimpleNamespace(source_system="s4p", source_schema="SAPHANADB", source_table=n.upper(),
                            target_catalog="c", target_schema="s", target_table=n, computed_column=None,
                            audit_columns='[{"tgt_column": "zdtim_created_utc", "dml_action": "insert"}]',  # valid since 3.4
                            s3bucket_log_path=None) for n in names]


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


def test_4_1_housekeeping_receives_each_tables_own_sync_rec(monkeypatch, tmp_path):
    # The flag set during t1's load reaches t1's housekeeping only; t2 starts from a fresh sync_rec.
    events = _run(monkeypatch, tmp_path, _tables("t1", "t2"), keys_changed={"t1"})
    assert dif.sync_sap_data_to_raw(None, "c.s", "saphana", "s4p", "MISC", "IntraDaily") is True
    assert [r["target_object_name"] for r in events.sync_recs] == ["c.s.t1", "c.s.t2"]
    assert [r["cluster_keys_changed"] for r in events.sync_recs] == [True, False]

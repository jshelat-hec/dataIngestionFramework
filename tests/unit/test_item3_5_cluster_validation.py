"""
Unit tests for fix-plan item 3.5 (owner, 2026-12-21: option A): sync_liquid_cluster checks a column-list
liquid_cluster_expression against the target table's columns before the ALTER, does not apply an invalid
list, and records every clustering problem in sync_rec["warnings"]; the Sync Summary and the parsed run
summary ("Warnings" column) show it. A clustering problem still does not fail the table (D2).
Run: uv run --no-project --with pytest --with pandas pytest tests/unit -q
"""
import json
import logging
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

import dataIngestionFramework as dif

COLUMNS = {"MANDT": "string", "STSMA": "string", "/PRA/DOC_NO": "string", "GJAHR": "decimal",
           "ERDAT": "date", "CPUTM": "timestamp", "BUZEI": "integer", "RAW": "binary", "FLAG": "boolean",
           "zdtim_created_utc": "timestamp"}


# ---------------------------------------------------------------- fakes

class _Type:
    def __init__(self, name):
        self._name = name

    def typeName(self):
        return self._name


class _Result:
    def __init__(self, rows):
        self._rows = rows

    def first(self):
        return self._rows[0] if self._rows else None

    def collect(self):
        return self._rows


class _Row(dict):
    def asDict(self):
        return dict(self)


class _FakeSpark:
    """DESCRIBE DETAIL answers with the given clustering; spark.table(...).schema with COLUMNS (or an error)."""
    def __init__(self, auto=False, clustered_by=(), columns=None, alter_error=None, table_error=None):
        self.queries = []
        self.auto, self.clustered_by = auto, list(clustered_by)
        self.columns = COLUMNS if columns is None else columns
        self.alter_error, self.table_error = alter_error, table_error

    def table(self, name):
        if self.table_error:
            raise self.table_error
        fields = [SimpleNamespace(name=n, dataType=_Type(t)) for n, t in self.columns.items()]
        return SimpleNamespace(schema=SimpleNamespace(fields=fields))

    def sql(self, query):
        self.queries.append(query)
        if query.upper().startswith("DESCRIBE DETAIL"):
            return _Result([_Row(clusterByAuto=self.auto, clusteringColumns=self.clustered_by)])
        if query.upper().startswith("ALTER TABLE") and self.alter_error:
            raise self.alter_error
        return _Result([])


def _tbl(expression, **extra):
    base = dict(source_system="s4p", source_schema="SAPHANADB", source_table="T1", target_catalog="c",
                target_schema="s", target_table="t1", liquid_cluster_expression=expression)
    base.update(extra)
    return SimpleNamespace(**base)


def _alters(spark):
    return [q for q in spark.queries if q.upper().startswith("ALTER TABLE")]


# ---------------------------------------------------------------- validate_cluster_columns

@pytest.mark.parametrize("expression", [
    "MANDT", "MANDT, STSMA", "mandt, `/PRA/DOC_NO`", " GJAHR , ERDAT,CPUTM, BUZEI ", "zdtim_created_utc",
])
def test_3_5_valid_lists_have_no_problems(expression):
    assert dif.validate_cluster_columns(expression, COLUMNS) == []


@pytest.mark.parametrize("expression, expected", [
    ("_ATUO_", ["not a column of the table: _ATUO_"]),
    ("MANDT, NOPE, `/PRA/X`", ["not a column of the table: NOPE, /PRA/X"]),
    ("MANDT,, STSMA", ["the list has an empty entry"]),
    ("MANDT, STSMA,", ["the list has an empty entry"]),
    ("MANDT, mandt, STSMA", ["listed more than once: MANDT"]),
    ("MANDT, STSMA, GJAHR, ERDAT, BUZEI", ["5 keys; Databricks allows at most 4"]),
    ("MANDT, RAW, FLAG", ["type not supported for a clustering key: RAW (binary), FLAG (boolean)"]),
])
def test_3_5_invalid_lists_name_the_problem(expression, expected):
    assert dif.validate_cluster_columns(expression, COLUMNS) == expected


def test_3_5_several_problems_are_all_reported():
    problems = dif.validate_cluster_columns("NOPE, RAW, RAW, MANDT, STSMA, GJAHR,", COLUMNS)
    assert problems == ["the list has an empty entry", "listed more than once: RAW",
                        "5 keys; Databricks allows at most 4", "not a column of the table: NOPE",
                        "type not supported for a clustering key: RAW (binary)"]


def test_3_5_get_table_column_types_reads_the_schema():
    assert dif.get_table_column_types(_FakeSpark(), "c.s.t1") == COLUMNS


def test_3_5_get_table_column_types_returns_none_on_error(caplog):
    lg = logging.getLogger("t35a")
    with caplog.at_level(logging.ERROR, logger="t35a"):
        assert dif.get_table_column_types(_FakeSpark(table_error=RuntimeError("TABLE_OR_VIEW_NOT_FOUND")), "c.s.t1", lg) is None
    assert "TABLE_OR_VIEW_NOT_FOUND" in caplog.text


# ---------------------------------------------------------------- sync_liquid_cluster

@pytest.mark.parametrize("expression, problem", [
    ("_ATUO_", "not a column of the table: _ATUO_"),
    ("MANDT, RAW", "type not supported for a clustering key: RAW (binary)"),
    ("MANDT, STSMA, GJAHR, ERDAT, BUZEI", "5 keys; Databricks allows at most 4"),
])
def test_3_5_invalid_list_is_not_applied_and_recorded(expression, problem, caplog):
    spark = _FakeSpark(auto=True)
    sync_rec = dif.init_sync_rec(_tbl(expression))
    lg = logging.getLogger("t35b")
    with caplog.at_level(logging.WARNING, logger="t35b"):
        assert dif.sync_liquid_cluster(spark, _tbl(expression), None, lg, sync_rec) is False
    assert _alters(spark) == []
    assert sync_rec["cluster_keys_changed"] is False
    assert len(sync_rec["warnings"]) == 1
    warning = sync_rec["warnings"][0]
    assert warning.startswith("Liquid clustering for c.s.t1 not changed: liquid_cluster_expression")
    assert f"'{expression}'" in warning and problem in warning
    assert warning in caplog.text


def test_3_5_valid_list_is_applied_without_warning():
    spark = _FakeSpark(auto=True)
    sync_rec = dif.init_sync_rec(_tbl("mandt, `/PRA/DOC_NO`"))
    assert dif.sync_liquid_cluster(spark, _tbl("mandt, `/PRA/DOC_NO`"), None, None, sync_rec) is True
    assert _alters(spark) == ["ALTER TABLE c.s.t1 CLUSTER BY (`mandt`, `/PRA/DOC_NO`)"]
    assert sync_rec["cluster_keys_changed"] is True
    assert sync_rec["warnings"] == []


def test_3_5_matching_clustering_reads_no_schema():
    spark = _FakeSpark(clustered_by=["MANDT", "STSMA"], table_error=AssertionError("schema must not be read"))
    sync_rec = dif.init_sync_rec(_tbl("MANDT, STSMA"))
    assert dif.sync_liquid_cluster(spark, _tbl("MANDT, STSMA"), None, None, sync_rec) is True
    assert _alters(spark) == [] and sync_rec["warnings"] == []


@pytest.mark.parametrize("expression", [None, "_AUTO_"])
def test_3_5_auto_is_not_validated(expression):
    spark = _FakeSpark(clustered_by=["MANDT"], table_error=AssertionError("schema must not be read"))
    sync_rec = dif.init_sync_rec(_tbl(expression))
    assert dif.sync_liquid_cluster(spark, _tbl(expression), None, None, sync_rec) is True
    assert _alters(spark) == ["ALTER TABLE c.s.t1 CLUSTER BY AUTO"] and sync_rec["warnings"] == []


def test_3_5_failed_alter_is_recorded():
    spark = _FakeSpark(alter_error=ValueError("DELTA_CLUSTERING_COLUMN_MISSING_STATS"))
    sync_rec = dif.init_sync_rec(_tbl("MANDT"))
    assert dif.sync_liquid_cluster(spark, _tbl("MANDT"), None, None, sync_rec) is False
    assert sync_rec["warnings"] == ["Liquid clustering for c.s.t1 not changed: "
                                    "ALTER TABLE c.s.t1 CLUSTER BY (`MANDT`) failed (error logged above)."]
    assert sync_rec["cluster_keys_changed"] is False


def test_3_5_failed_auto_alter_is_recorded():
    spark = _FakeSpark(alter_error=ValueError("boom"))
    sync_rec = dif.init_sync_rec(_tbl(None))
    assert dif.sync_liquid_cluster(spark, _tbl(None), None, None, sync_rec) is False
    assert sync_rec["warnings"] == ["Liquid clustering for c.s.t1 not changed: "
                                    "ALTER TABLE c.s.t1 CLUSTER BY AUTO failed (error logged above)."]


def test_3_5_unreadable_clustering_or_schema_is_recorded(monkeypatch):
    sync_rec = dif.init_sync_rec(_tbl("MANDT"))
    assert dif.sync_liquid_cluster(_FakeSpark(table_error=RuntimeError("x")), _tbl("MANDT"), None, None, sync_rec) is False
    monkeypatch.setattr(dif, "get_table_clustering", lambda *a, **k: None)
    assert dif.sync_liquid_cluster(_FakeSpark(), _tbl("MANDT"), None, None, sync_rec) is False
    assert sync_rec["warnings"] == [
        "Liquid clustering for c.s.t1 not changed: could not read its columns to check liquid_cluster_expression 'MANDT'.",
        "Liquid clustering for c.s.t1 not changed: could not read its current clustering."]


def test_3_5_unexpected_error_is_recorded(monkeypatch):
    def boom(*a, **k):
        raise RuntimeError("unexpected")
    monkeypatch.setattr(dif, "get_table_clustering", boom)
    sync_rec = dif.init_sync_rec(_tbl("MANDT"))
    assert dif.sync_liquid_cluster(_FakeSpark(), _tbl("MANDT"), None, None, sync_rec) is False
    assert sync_rec["warnings"] == ["Liquid clustering for c.s.t1 not changed: unexpected error in sync_liquid_cluster: unexpected"]


def test_3_5_works_without_sync_rec():
    assert dif.sync_liquid_cluster(_FakeSpark(), _tbl("NOPE"), None, None) is False
    assert dif.sync_liquid_cluster(_FakeSpark(), _tbl("NOPE"), None, None, None) is False


def test_3_5_init_sync_rec_starts_with_no_warnings():
    assert dif.init_sync_rec(_tbl(None))["warnings"] == []


# ---------------------------------------------------------------- Sync Summary and parsed summary

def test_3_5_warning_reaches_the_sync_summary_and_the_table_completes(monkeypatch, caplog):
    """load_data_from_source_system with every step but sync_liquid_cluster replaced: the table still
    succeeds, and the logged Sync Summary carries the clustering warning."""
    monkeypatch.setattr(dif, "load_source_table_columns", lambda *a, **k: MagicMock())
    monkeypatch.setattr(dif, "check_and_create_target_table", lambda *a, **k: "Yes")
    monkeypatch.setattr(dif, "load_target_table_columns", lambda *a, **k: MagicMock())
    monkeypatch.setattr(dif, "build_column_map", lambda *a, **k: MagicMock())
    monkeypatch.setattr(dif, "get_target_table_timestamp", lambda *a, **k: True)
    monkeypatch.setattr(dif, "sync_table_data", lambda *a, **k: True)
    monkeypatch.setattr(dif, "dedup_target_table", lambda *a, **k: True)
    real_exec_query = dif.exec_query

    def exec_query(spark, jdbc, query, lg=None, *args, **kwargs):
        if query.startswith("select count(*)"):
            return _Result([[566]])
        return real_exec_query(spark, jdbc, query, lg, *args, **kwargs)
    monkeypatch.setattr(dif, "exec_query", exec_query)

    spark = _FakeSpark(clustered_by=["MANDT", "STSMA"])
    spark.createDataFrame = MagicMock()
    tbl = _tbl("MANDT, NOPE", audit_columns='[{"tgt_column": "zdtim_created_utc", "dml_action": "insert"}]',
               timestamp_expression=None, timestamp_query=None, post_sync_sql=None)
    sync_rec = dif.init_sync_rec(tbl)
    lg = logging.getLogger("t35c")
    with caplog.at_level(logging.INFO, logger="t35c"):
        assert dif.load_data_from_source_system(spark, {"url": "x"}, tbl, sync_rec, lg) is True
    assert sync_rec["error"] is None
    assert _alters(spark) == []
    summary = [r.getMessage() for r in caplog.records if r.getMessage().startswith("Sync Summary:")]
    assert len(summary) == 1
    logged = json.loads(summary[0][len("Sync Summary:"):])
    assert logged["warnings"] == ["Liquid clustering for c.s.t1 not changed: liquid_cluster_expression 'MANDT, NOPE' "
                                  "is not valid: not a column of the table: NOPE. Fix the config row."]
    assert logged["tgt_table_record_count"] == 566


PREFIX = "Datetime: 2026-12-21 10:00:00,000 | Level: INFO | Function: f | Line#: 1 | Message: "


def _segment(name, warnings=None):
    rec = {"target_object_name": name, "error": None, "load_type": "wipeNload", "records_inserted": 1}
    if warnings is not None:
        rec["warnings"] = warnings
    return (PREFIX + f"Sync started for table: {name}\n"
            + PREFIX + "Sync Summary: " + json.dumps(rec, indent=4, sort_keys=True) + "\n"
            + PREFIX + f"Sync completed for table: {name}\n")


def test_3_5_parsed_summary_has_a_warnings_column(tmp_path):
    log = tmp_path / "run.log"
    log.write_text(_segment("c.s.t1", ["first; with a semicolon", "second"]) + _segment("c.s.t2", [])
                   + _segment("c.s.t3"), encoding="utf-8")          # t3: a log written before item 3.5
    df = dif.parse_sync_log(str(log), format_output=False)
    assert list(df["Sync Status"]) == ["completed"] * 3
    assert df.loc[0, "Warnings"] == "first; with a semicolon | second"
    assert df.loc[1, "Warnings"] is None and df.loc[2, "Warnings"] is None
    assert list(df.columns).index("Warnings") == list(df.columns).index("Error") + 1


def test_3_5_printed_csv_keeps_the_warning_in_one_field(tmp_path):
    log = tmp_path / "run.log"
    log.write_text(_segment("c.s.t1", ["a; b"]), encoding="utf-8")
    csv_text = dif.parse_sync_log(str(log)).to_csv(sep=";", index=False)
    import csv, io
    rows = list(csv.reader(io.StringIO(csv_text), delimiter=";"))
    assert rows[1][rows[0].index("Warnings")] == "a; b"

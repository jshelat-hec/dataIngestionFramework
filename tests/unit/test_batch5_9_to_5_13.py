"""
Unit tests for fix-plan batch 5, items 5.9 to 5.13:
  5.9  unused helpers removed; U5: build_column_clause and the column helpers still in use
  5.10 run parameters (widgets) validated; config query binds them as named parameters (U7)
  5.11 the entry-point notebook fails when a job parameter (widget) is missing or empty (D8, U7)
  5.13 duplicate config rows for one target table fail the run before any table is loaded (U7)
Run: uv run --no-project --with pytest --with pandas pytest tests/unit -q

Spark is not available locally (Java 8), so the column helpers run against a small stand-in for
pyspark.sql.functions and DataFrame that supports the operations they use: col, isNull, isNotNull, rlike, &,
asc, desc, filter, orderBy and collect. The same helpers are checked on real Spark in the Dev test
tests/dev/test_batch5_9_to_5_13.py.
"""
import json
import os
import re
import runpy
import sys
import types
from types import SimpleNamespace

import pytest

import dataIngestionFramework as dif


# ---------------------------------------------------------------- Spark stand-ins for the column helpers

class _Expr:
    """Base class; tests install it as dif.Column so build_column_clause applies the filter."""


class _Pred(_Expr):
    def __init__(self, fn):
        self.fn = fn

    def __and__(self, other):
        return _Pred(lambda r: self.fn(r) and other.fn(r))


class _Col(_Expr):
    def __init__(self, name):
        self.name = name

    def isNull(self):
        return _Pred(lambda r: r.get(self.name) is None)

    def isNotNull(self):
        return _Pred(lambda r: r.get(self.name) is not None)

    def rlike(self, pattern):
        return _Pred(lambda r: r.get(self.name) is not None and re.search(pattern, r[self.name]) is not None)

    def asc(self):
        return ("asc", self.name)

    def desc(self):
        return ("desc", self.name)


class _Row(dict):
    pass


class _DF:
    def __init__(self, rows):
        self.rows = [dict(r) for r in rows]

    def filter(self, pred):
        return _DF([r for r in self.rows if pred.fn(r)])

    def orderBy(self, *keys):
        rows = list(self.rows)
        # a bare column sorts ascending; Spark defaults: ascending puts NULLs first, descending puts NULLs last
        keys = [("asc", k.name) if isinstance(k, _Col) else k for k in keys]
        for direction, name in reversed(keys):
            present = [r for r in rows if r.get(name) is not None]
            missing = [r for r in rows if r.get(name) is None]
            present.sort(key=lambda r: r[name], reverse=(direction == "desc"))
            rows = missing + present if direction == "asc" else present + missing
        return _DF(rows)

    def collect(self):
        return [_Row(r) for r in self.rows]


@pytest.fixture
def fake_spark_functions(monkeypatch):
    monkeypatch.setattr(dif, "func", SimpleNamespace(col=_Col))
    monkeypatch.setattr(dif, "Column", _Expr)


def _map_row(src=None, src_pos=None, src_pk_pos=None, tgt=None, tgt_pos=None, tgt_pk_pos=None, dml=None, expr=None):
    return {"src_column_name": src, "src_column_position": src_pos,
            "src_pk_column_name": src if src_pk_pos else None, "src_pk_column_position": src_pk_pos,
            "tgt_column_name": tgt, "tgt_column_position": tgt_pos,
            "tgt_pk_column_name": tgt if tgt_pk_pos else None, "tgt_pk_column_position": tgt_pk_pos,
            "dml_action": dml, "src_column_expression": expr}


# Column map in the shape build_column_map returns, deliberately not in position order.
COLUMN_MAP = [
    _map_row("/PRA/DOC_NO", 3, 2, "/PRA/DOC_NO", 3, 2),                 # key column with special characters
    _map_row("MANDT", 1, 1, "MANDT", 1, 1),                             # first key column
    _map_row("BUKRS", 2, None, "BUKRS", 2, None),                       # non-key column
    _map_row("NEW_IN_SOURCE", 4, None, None, None, None),               # not in the target yet
    _map_row("GJAHR", 5, 3, None, None, None),                          # key column missing in the target
    _map_row("RCLNT_RLDNR", 7, None, "RCLNT_RLDNR", 7, None, expr="(src.RCLNT||src.RLDNR)"),             # computed
    _map_row("ZDB_LC_TIMESTAMP", 6, None, "ZDB_LC_TIMESTAMP", 6, None, expr="cast(src.TIMESTAMP/1000000 as int)"),
    _map_row(None, None, None, "zdtim_updated_utc", 9, None, dml="insert,update"),                     # audit
    _map_row(None, None, None, "zdtim_created_utc", 8, None, dml="insert"),                            # audit
]


# ---------------------------------------------------------------- 5.9: unused helpers removed

REMOVED_HELPERS = [
    # listed in 3.14 of the project summary
    "get_src_nonkey_columns_as_list", "get_tgt_columns_as_list", "get_tgt_nonkey_columns_as_list",
    "get_tgt_additional_columns_as_list", "get_all_columns_as_join", "get_nonkey_columns_as_join",
    "get_additional_columns_as_join", "bld_upd_expr_for_audit_columns", "download_logfile_from_s3",
    # unused since the de-dup rewrite (2.1) and the clustering sync (3.2)
    "get_tgt_pkey_columns_as_list", "get_audit_columns_as_list", "get_cluster_columns_as_list",
    "get_pkey_columns_as_join", "get_audit_columns_as_join",
]
KEPT_HELPERS = ["build_column_clause", "get_src_columns_as_list", "get_src_pkey_columns_as_list",
                "get_src_additional_columns_as_list", "get_tgt_pkey_column_names", "get_insert_timestamp_column",
                "upload_logfile_to_s3"]


@pytest.mark.parametrize("name", REMOVED_HELPERS)
def test_5_9_unused_helper_removed(name):
    assert not hasattr(dif, name)


@pytest.mark.parametrize("name", KEPT_HELPERS)
def test_5_9_used_helper_kept(name):
    assert callable(getattr(dif, name))


def test_5_9_no_remaining_reference_to_removed_helpers():
    with open(dif.__file__, encoding="utf-8") as f:
        source = f.read()
    referenced = [name for name in REMOVED_HELPERS if re.search(rf"\b{name}\b", source)]
    assert referenced == []


# ---------------------------------------------------------------- U5: build_column_clause

def test_u5_build_column_clause_needs_a_column_name(fake_spark_functions, capsys):
    assert dif.build_column_clause(_DF(COLUMN_MAP)) == ""
    assert "At least one of 'src_col_name' or 'tgt_col_name' must be provided." in capsys.readouterr().out


def test_u5_build_column_clause_source_list_filtered_ordered_quoted(fake_spark_functions):
    flt = dif.func.col("src_column_name").isNotNull() & dif.func.col("tgt_column_name").isNotNull() & \
        dif.func.col("src_column_expression").isNull()
    assert dif.build_column_clause(_DF(COLUMN_MAP), "src_column_name", None, flt, "src_column_position", "asc",
                                   "src", "", '"', "No") == 'src."MANDT", src."BUKRS", src."/PRA/DOC_NO"'


def test_u5_build_column_clause_no_filter_keeps_all_rows_with_a_value(fake_spark_functions):
    rows = [r for r in COLUMN_MAP if r["src_column_position"] is not None]
    assert dif.build_column_clause(_DF(rows), "src_column_name", None, None, "src_column_position") == \
        "`MANDT`, `BUKRS`, `/PRA/DOC_NO`, `NEW_IN_SOURCE`, `GJAHR`, `ZDB_LC_TIMESTAMP`, `RCLNT_RLDNR`"


def test_u5_build_column_clause_order_forms(fake_spark_functions):
    flt = dif.func.col("src_pk_column_name").isNotNull()
    df = _DF(COLUMN_MAP)
    # string with default_order "desc"
    assert dif.build_column_clause(df, "src_column_name", None, flt, "src_pk_column_position", "desc", "", "", "") == \
        "GJAHR, /PRA/DOC_NO, MANDT"
    # tuple
    assert dif.build_column_clause(df, "src_column_name", None, flt, ("src_pk_column_position", "asc"), "desc", "", "", "") == \
        "MANDT, /PRA/DOC_NO, GJAHR"
    # list of tuples: first key wins, second breaks ties
    rows = [_map_row("B", 2, None, "B", 2, None), _map_row("A", 1, None, "A", 1, None), _map_row("C", 3, None, "C", 3, None)]
    for r in rows:
        r["grp"] = 1 if r["src_column_name"] in ("A", "C") else 2
    assert dif.build_column_clause(_DF(rows), "src_column_name", None, None,
                                   [("grp", "asc"), ("src_column_position", "desc")], "asc", "", "", "") == "C, A, B"


def test_u5_build_column_clause_join_form(fake_spark_functions):
    flt = dif.func.col("src_column_name").isNotNull() & dif.func.col("tgt_column_name").isNotNull() & \
        dif.func.col("dml_action").isNull() & dif.func.col("src_column_expression").isNull()
    assert dif.build_column_clause(_DF(COLUMN_MAP), "tgt_column_name", "src_column_name", flt, "tgt_column_position",
                                   "asc", "tgt", "src", "`", "No") == \
        "tgt.`MANDT` = src.`MANDT` and tgt.`BUKRS` = src.`BUKRS` and tgt.`/PRA/DOC_NO` = src.`/PRA/DOC_NO`"


def test_u5_build_column_clause_target_only_form(fake_spark_functions):
    flt = dif.func.col("dml_action").isNotNull()
    assert dif.build_column_clause(_DF(COLUMN_MAP), None, "tgt_column_name", flt, "tgt_column_position", "asc",
                                   "", "tgt", "`", "No") == "tgt.`zdtim_created_utc`, tgt.`zdtim_updated_utc`"


def test_u5_build_column_clause_aliasing(fake_spark_functions):
    flt = dif.func.col("src_column_expression").isNotNull()
    assert dif.build_column_clause(_DF(COLUMN_MAP), "src_column_expression", None, flt, "src_column_position", "asc",
                                   "", "", "", "Yes") == \
        "cast(src.TIMESTAMP/1000000 as int) as ZDB_LC_TIMESTAMP, (src.RCLNT||src.RLDNR) as RCLNT_RLDNR"


def test_u5_build_column_clause_empty_after_filter(fake_spark_functions):
    flt = dif.func.col("dml_action").rlike(r"\bdelete\b")
    assert dif.build_column_clause(_DF(COLUMN_MAP), "tgt_column_name", None, flt, "tgt_column_position") == ""


def test_u5_build_column_clause_error_returns_empty_string(fake_spark_functions, capsys):
    assert dif.build_column_clause(_DF([{"src_column_position": 1}]), "src_column_name", None, None,
                                   "src_column_position") == ""
    assert "Function: build_column_clause Error:" in capsys.readouterr().out


# ---------------------------------------------------------------- U5: helpers used by sync_table_data

def test_u5_src_columns_for_the_read_query(fake_spark_functions):
    # in source and target, not computed, not audit; source position order; HANA double quotes
    assert dif.get_src_columns_as_list(_DF(COLUMN_MAP), "src") == 'src."MANDT", src."BUKRS", src."/PRA/DOC_NO"'


def test_u5_src_pkey_columns_for_the_order_by(fake_spark_functions):
    # key order; GJAHR is a source key column missing in the target and is left out
    assert dif.get_src_pkey_columns_as_list(_DF(COLUMN_MAP), "src", "asc", '"', "No") == 'src."MANDT", src."/PRA/DOC_NO"'


def test_u5_src_additional_columns_for_computed_columns(fake_spark_functions):
    # the call made by sync_table_data: no prefix, no quotes, aliased to the target column
    assert dif.get_src_additional_columns_as_list(_DF(COLUMN_MAP), "", "asc", '', "Yes") == \
        "cast(src.TIMESTAMP/1000000 as int) as ZDB_LC_TIMESTAMP, (src.RCLNT||src.RLDNR) as RCLNT_RLDNR"


def test_u5_helpers_return_empty_string_without_matching_columns(fake_spark_functions):
    only_audit = [r for r in COLUMN_MAP if r["dml_action"]]
    assert dif.get_src_columns_as_list(_DF(only_audit), "src") == ""
    assert dif.get_src_pkey_columns_as_list(_DF(only_audit), "src") == ""
    assert dif.get_src_additional_columns_as_list(_DF(only_audit)) == ""


def test_u5_dedup_helpers_on_the_same_map(fake_spark_functions, monkeypatch):
    # get_tgt_pkey_column_names and get_insert_timestamp_column use select() before collect()
    monkeypatch.setattr(_DF, "select", lambda self, *cols: _DF([{c: r.get(c) for c in cols} for r in self.rows]),
                        raising=False)
    assert dif.get_tgt_pkey_column_names(_DF(COLUMN_MAP)) == ["MANDT", "/PRA/DOC_NO"]
    assert dif.get_insert_timestamp_column(_DF(COLUMN_MAP)) == "`zdtim_created_utc`"


class _SqlSpark:
    def __init__(self):
        self.queries = []

    def sql(self, query):
        self.queries.append(query)
        return SimpleNamespace(collect=lambda: [])


def test_u5_create_target_table_pkey_statement(fake_spark_functions):
    src = [{"src_column_name": "BUKRS", "src_pk_column_name": None, "src_pk_column_position": None},
           {"src_column_name": "/PRA/DOC_NO", "src_pk_column_name": "/PRA/DOC_NO", "src_pk_column_position": 2},
           {"src_column_name": "MANDT", "src_pk_column_name": "MANDT", "src_pk_column_position": 1}]
    spark = _SqlSpark()
    tbl = SimpleNamespace(target_catalog="c", target_schema="s", target_table="t")
    assert dif.create_target_table_pkey(spark, tbl, _DF(src), None) is True
    assert spark.queries == ["ALTER TABLE c.s.t ADD PRIMARY KEY (`MANDT`, `/PRA/DOC_NO`) RELY"]


def test_u5_create_target_table_pkey_without_key_columns(fake_spark_functions, capsys):
    spark = _SqlSpark()
    tbl = SimpleNamespace(target_catalog="c", target_schema="s", target_table="t")
    src = [{"src_column_name": "BUKRS", "src_pk_column_name": None, "src_pk_column_position": None}]
    assert dif.create_target_table_pkey(spark, tbl, _DF(src), None) is True
    assert spark.queries == []
    assert "No primary key found for table t." in capsys.readouterr().out


# ---------------------------------------------------------------- 5.10 / U7: run parameter validation

VALID = ("bi_test.db_jobctl", "saphana", "s4p", "MISC", "IntraDaily")


@pytest.mark.parametrize("params", [
    VALID,
    ("c.s", "saphana", "s4p", "%", "%"),
    ("dev_data_ingestion_framework.config", "saphana", "s4p", "Prod Workload", "IntraDaily"),
    ("bi_test.db_jobctl", "saphana", "freestone-procount", "MIS%", "Intra_Daily"),
    ("bi_test.db_jobctl", "sql", "enertia", "ACCT", "Daily-1"),
])
def test_u7_valid_run_parameters(params):
    assert dif.validate_run_parameters(*params) == ""


@pytest.mark.parametrize("index, value, message", [
    (0, "", "catalog_name is missing or empty"),
    (0, None, "catalog_name is missing or empty"),
    (0, "bi_test", "catalog_name 'bi_test' is not valid"),
    (0, "a.b.c", "catalog_name 'a.b.c' is not valid"),
    (0, "bi_test.db_jobctl; DROP TABLE x", "catalog_name 'bi_test.db_jobctl; DROP TABLE x' is not valid"),
    (0, "`bi_test`.db_jobctl", "is not valid"),
    (1, "  ", "source_type is missing or empty"),
    (1, "saphana.x", "source_type 'saphana.x' is not valid"),
    (1, "sap hana", "source_type 'sap hana' is not valid"),
    (2, "s4p'", "source_system 's4p'' is not valid"),
    (2, "s4p/x", "source_system 's4p/x' is not valid"),
    (3, "MISC' OR '1'='1", "data_sync_category 'MISC' OR '1'='1' is not valid"),
    (3, "MISC;", "data_sync_category 'MISC;' is not valid"),
    (3, None, "data_sync_category is missing or empty"),
    (4, "Intra\nDaily", "data_sync_frequency"),
    (4, "", "data_sync_frequency is missing or empty"),
])
def test_u7_invalid_run_parameter_named(index, value, message):
    params = list(VALID)
    params[index] = value
    assert message in dif.validate_run_parameters(*params)


def test_u7_every_invalid_parameter_reported():
    error = dif.validate_run_parameters("bad", "saphana", "s4p", "MISC'", "")
    assert error.split("; ")[0].startswith("catalog_name 'bad' is not valid")
    assert "data_sync_category 'MISC'' is not valid" in error
    assert "data_sync_frequency is missing or empty" in error
    assert "source_type" not in error and "source_system" not in error


class _ArgsSpark:
    """spark.sql stand-in that records named parameters; rejects args=None so the old call form is detected."""
    def __init__(self, rows=()):
        self.calls = []
        self.rows = list(rows)

    def sql(self, query, args=None):
        self.calls.append((query, args))
        return SimpleNamespace(collect=lambda: list(self.rows))


def test_5_10_source_system_init_binds_values_as_parameters():
    spark = _ArgsSpark(rows=["row1"])
    assert dif.source_system_init(spark, "bi_test.db_jobctl", "saphana", "s4p", "MIS%", "IntraDaily") == ["row1"]
    (query, args), = spark.calls
    assert "from bi_test.db_jobctl.saphana_source_table as t inner join bi_test.db_jobctl.source_system as s" in query
    for marker in (":source_type", ":source_system", ":data_sync_category", ":data_sync_frequency"):
        assert marker in query
    for literal in ("'saphana'", "'s4p'", "'MIS%'", "'IntraDaily'"):
        assert literal not in query
    assert args == {"source_type": "saphana", "source_system": "s4p",
                    "data_sync_category": "MIS%", "data_sync_frequency": "IntraDaily"}


def test_5_10_source_system_init_rejects_invalid_values_without_a_query(capsys):
    spark = _ArgsSpark()
    assert dif.source_system_init(spark, "bi_test.db_jobctl", "saphana", "s4p", "MISC' OR '1'='1", "%") == []
    assert spark.calls == []
    assert "Invalid run parameter(s): data_sync_category 'MISC' OR '1'='1' is not valid" in capsys.readouterr().out


def test_5_10_exec_query_without_args_keeps_the_one_argument_call():
    class _OneArgSpark:
        def __init__(self):
            self.queries = []

        def sql(self, query):
            self.queries.append(query)
            return "df"
    spark = _OneArgSpark()
    assert dif.exec_query(spark, {}, "select 1") == "df"
    assert spark.queries == ["select 1"]


def test_5_10_exec_query_passes_args():
    spark = _ArgsSpark()
    dif.exec_query(spark, {}, "select :x", None, args={"x": 1})
    assert spark.calls == [("select :x", {"x": 1})]


def test_5_10_invalid_parameter_fails_run_before_secret_and_config(monkeypatch, capsys):
    called = []
    monkeypatch.setattr(dif, "get_source_system_option", lambda scope: called.append("secret") or {"url": "x"})
    monkeypatch.setattr(dif, "source_system_init", lambda *a: called.append("config") or [])
    monkeypatch.setattr(dif, "setup_logging", lambda *a: called.append("logging") or (None, None))
    assert dif.sync_sap_data_to_raw(None, "bi_test.db_jobctl", "saphana", "s4p", "MISC'; --", "IntraDaily") is False
    assert called == []
    out = capsys.readouterr().out
    assert "sync_sap_data_to_raw: Invalid run parameter(s): data_sync_category 'MISC'; --' is not valid" in out
    assert "No tables were synced." in out


# ---------------------------------------------------------------- 5.13 / U7: duplicate config rows

def _tbl(target_table="tj30", target_schema="s", **kw):
    base = dict(target_catalog="c", target_schema=target_schema, target_table=target_table,
                source_schema="SAPHANADB", source_table=target_table.upper(), s3bucket_log_path=None,
                audit_columns=json.dumps([{"tgt_column": "zdtim_created_utc", "dml_action": "insert"}]),
                computed_column=None)
    base.update(kw)
    return SimpleNamespace(**base)


def test_5_13_find_duplicate_target_tables():
    rows = [_tbl("tj30"), _tbl("tj30t"), _tbl("TJ30"), _tbl("tj30", target_schema="other"), _tbl("bkpf"), _tbl("bkpf")]
    assert dif.find_duplicate_target_tables(rows) == ["c.s.tj30 (2 rows)", "c.s.bkpf (2 rows)"]
    assert dif.find_duplicate_target_tables([_tbl("tj30"), _tbl("tj30t")]) == []
    assert dif.find_duplicate_target_tables([]) == []


def test_5_13_duplicate_rows_fail_run_before_any_table(monkeypatch, tmp_path):
    attempted = []
    real_setup = dif.setup_logging
    monkeypatch.setattr(dif, "get_source_system_option", lambda scope: {"url": "x"})
    monkeypatch.setattr(dif, "source_system_init", lambda *a: [_tbl("tj30"), _tbl("tj30t"), _tbl("tj30")])
    monkeypatch.setattr(dif, "setup_logging",
                        lambda logtype, prefix, log_dir, fq: real_setup(logtype, f"{prefix}_{tmp_path.name}",
                                                                        str(tmp_path), str(tmp_path / "run.log")))
    monkeypatch.setattr(dif, "upload_logfile_to_s3", lambda *a, **k: None)
    monkeypatch.setattr(dif, "load_data_from_source_system", lambda *a, **k: attempted.append(a[2].target_table) or True)
    assert dif.sync_sap_data_to_raw(None, "c.s", "saphana", "s4p", "MISC", "IntraDaily") is False
    assert attempted == []
    log = (tmp_path / "run.log").read_text(encoding="utf-8")
    assert "Duplicate config rows: more than one row in c.s.saphana_source_table loads c.s.tj30 (2 rows)" in log
    assert "Sync started for table" not in log


def test_5_13_distinct_rows_still_sync(monkeypatch, tmp_path):
    attempted = []
    real_setup = dif.setup_logging
    monkeypatch.setattr(dif, "get_source_system_option", lambda scope: {"url": "x"})
    monkeypatch.setattr(dif, "source_system_init", lambda *a: [_tbl("tj30"), _tbl("tj30t")])
    monkeypatch.setattr(dif, "setup_logging",
                        lambda logtype, prefix, log_dir, fq: real_setup(logtype, f"{prefix}_{tmp_path.name}",
                                                                        str(tmp_path), str(tmp_path / "run.log")))
    monkeypatch.setattr(dif, "upload_logfile_to_s3", lambda *a, **k: None)
    monkeypatch.setattr(dif, "load_data_from_source_system", lambda *a, **k: attempted.append(a[2].target_table) or True)
    monkeypatch.setattr(dif, "vacuum_and_optimize", lambda *a, **k: True)
    assert dif.sync_sap_data_to_raw(None, "c.s", "saphana", "s4p", "MISC", "IntraDaily") is True
    assert attempted == ["tj30", "tj30t"]


# ---------------------------------------------------------------- 5.11 / U7: notebook job parameters

MAIN_NOTEBOOK = os.path.join(os.path.dirname(dif.__file__), "sap2databricks_raw_layer_main.py")
ALL_WIDGETS = {"catalog_name": "bi_test.db_jobctl", "source_type": "saphana", "source_system": "s4p",
               "data_sync_category": "MISC", "data_sync_frequency": "IntraDaily"}


def _run_main(monkeypatch, widgets, status=True, calls=None):
    """Run the entry-point notebook with stand-ins for dbutils, SparkSession and sync_sap_data_to_raw.
    Sync calls are appended to `calls`, which the caller can inspect even when the notebook raises."""
    calls = calls if calls is not None else []

    class _Widgets:
        def get(self, name):
            if name not in widgets:
                raise ValueError(f"InputWidgetNotDefined: No input widget named {name} is defined")
            return widgets[name]

    class _Conf:
        def set(self, *a, **k):
            pass

    spark = SimpleNamespace(conf=_Conf())
    module = types.ModuleType("sap_databricks_sync_sdk.src.dataIngestionFramework")
    module.SparkSession = SimpleNamespace(builder=SimpleNamespace(getOrCreate=lambda: spark))
    module.dbutils = SimpleNamespace(widgets=_Widgets())
    module.sync_sap_data_to_raw = lambda *a: calls.append(a) or status
    package = types.ModuleType("sap_databricks_sync_sdk")
    src = types.ModuleType("sap_databricks_sync_sdk.src")
    package.src, src.dataIngestionFramework = src, module
    monkeypatch.setitem(sys.modules, "sap_databricks_sync_sdk", package)
    monkeypatch.setitem(sys.modules, "sap_databricks_sync_sdk.src", src)
    monkeypatch.setitem(sys.modules, "sap_databricks_sync_sdk.src.dataIngestionFramework", module)
    runpy.run_path(MAIN_NOTEBOOK, run_name="__main__")
    return calls, spark


def test_5_11_all_widgets_set_runs_sync(monkeypatch, capsys):
    calls, spark = _run_main(monkeypatch, dict(ALL_WIDGETS))
    assert calls == [(spark, "bi_test.db_jobctl", "saphana", "s4p", "MISC", "IntraDaily")]
    assert "Data sync completed: all tables synced." in capsys.readouterr().out


def test_5_11_missing_widgets_fail_without_sync(monkeypatch):
    calls = []
    widgets = {k: v for k, v in ALL_WIDGETS.items() if k not in ("catalog_name", "data_sync_category")}
    with pytest.raises(RuntimeError, match=r"Missing job parameters \(widgets\): catalog_name, data_sync_category\. "):
        _run_main(monkeypatch, widgets, calls=calls)
    assert calls == []


def test_5_11_empty_widget_counts_as_missing(monkeypatch):
    calls = []
    widgets = dict(ALL_WIDGETS, data_sync_frequency="  ")
    with pytest.raises(RuntimeError, match=r"Missing job parameters \(widgets\): data_sync_frequency\. "):
        _run_main(monkeypatch, widgets, calls=calls)
    assert calls == []


def test_5_11_no_fallback_to_defaults(monkeypatch):
    # the old notebook synced category '%' from bi_test.db_jobctl when widgets were missing
    calls = []
    with pytest.raises(RuntimeError, match="no tables were synced"):
        _run_main(monkeypatch, {}, calls=calls)
    assert calls == []


def test_5_11_failed_sync_still_fails_the_notebook(monkeypatch):
    with pytest.raises(RuntimeError, match="Data sync failed for SourceType: saphana, SourceSystem: s4p"):
        _run_main(monkeypatch, dict(ALL_WIDGETS), status=False)

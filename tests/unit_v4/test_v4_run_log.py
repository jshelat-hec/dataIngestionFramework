"""
Unit tests for version 4, the run log table (version4/version4_fix_plan.md, decisions L1-L11, items 4.1-4.3).
Run: uv run --no-project --with pytest --with pandas pytest tests/unit_v4 -q
"""
import io
import json
import logging
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

import dataIngestionFramework as dif
from test_item2_3_4_2_truncate_metrics import _FakeSpark as _SyncSpark, _tbl as _sync_tbl, _patch_columns

VERSION4 = Path(__file__).resolve().parent.parent.parent / "version4"

# The 24 keys of the version 3 Sync Summary (init_sync_rec in version3, including warnings from item 3.5).
# Owner requirement (2026-12-21): every one of them is a column of the run log table.
V3_SYNC_SUMMARY_KEYS = [
    "source_object_name", "target_object_name", "load_type", "error", "target_timestamp1", "target_timestamp2",
    "adjusted_target_timestamp1", "adjusted_target_timestamp2", "source_timestamp1", "source_timestamp2",
    "filter_expression", "records_read", "records_inserted", "records_updated", "records_deleted",
    "src_table_record_count", "tgt_table_record_count", "sync_start_time", "sync_end_time", "sync_time_in_minutes",
    "dedup_rows_deleted", "dedup_tied_keys", "cluster_keys_changed", "warnings",
]
COLUMN_NAMES = [c[0] for c in dif.SYNC_LOG_COLUMNS]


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


class _Writer:
    def __init__(self, spark, rows):
        self.spark, self.rows = spark, rows

    def format(self, *a):
        return self

    def mode(self, mode):
        self.spark.modes.append(mode)
        return self

    def saveAsTable(self, name):
        if self.spark.fail_write:
            raise RuntimeError("[TABLE_OR_VIEW_NOT_FOUND] no log table")
        self.spark.saved.append((name, self.rows))


class _LogSpark:
    """createDataFrame + write.saveAsTable recorded; sql() answers by prefix."""
    def __init__(self, responses=None, fail_write=False, fail_sql=None):
        self.responses = responses or {}
        self.fail_write, self.fail_sql = fail_write, fail_sql
        self.saved, self.modes, self.queries, self.schemas = [], [], [], []

    def createDataFrame(self, rows, schema):
        self.schemas.append(schema)
        return SimpleNamespace(write=_Writer(self, rows))

    def sql(self, query, args=None):
        self.queries.append((" ".join(query.split()), args))
        if self.fail_sql and self.fail_sql in query:
            raise RuntimeError("delete failed")
        for prefix, rows in self.responses.items():
            if query.strip().lower().startswith(prefix.lower()):
                return _Result(rows)
        return _Result([])


def _cfg(name="t1", **extra):
    base = dict(source_type="saphana", source_system="s4p", source_schema="SAPHANADB", source_table=name.upper(),
                target_catalog="c", target_schema="s", target_table=name, computed_column=None,
                audit_columns='[{"tgt_column": "zdtim_created_utc", "dml_action": "insert"}]',
                sync_order=100, data_sync_category="MISC", data_sync_frequency="IntraDaily",
                timestamp_adjustment_minutes=1, liquid_cluster_expression="MANDT")
    base.update(extra)
    return SimpleNamespace(**base)


# ---------------------------------------------------------------- 4.1: dif_logs_table_name

@pytest.mark.parametrize("name", ["bi_test.db_jobctl.dif_sync_log", "a.b.c", "CAT_1.Sch2.tbl_3"])
def test_4_1_valid_log_table_names(name):
    assert dif.validate_log_table_name(name) == ""


@pytest.mark.parametrize("name", [None, "", "db_jobctl.dif_sync_log", "a.b.c.d", "a.b.`c`", "a.b.c; drop table x",
                                  "a.b.c d", "a-b.c.d", 42])
def test_4_1_invalid_log_table_names(name):
    assert "is not valid: use catalog.schema.table" in dif.validate_log_table_name(name)


def test_4_1_log_table_name_read_from_source_system(caplog):
    spark = _LogSpark({"select dif_logs_table_name": [("bi_test.db_jobctl.dif_sync_log ",)]})
    assert dif.get_dif_logs_table_name(spark, "bi_test.db_jobctl", "saphana", "s4p") == "bi_test.db_jobctl.dif_sync_log"
    query, args = spark.queries[0]
    assert query == ("select dif_logs_table_name from bi_test.db_jobctl.source_system "
                     "where source_type = :source_type and source_system = :source_system")
    assert args == {"source_type": "saphana", "source_system": "s4p"}


@pytest.mark.parametrize("rows, expected", [
    ([], "No dif_logs_table_name"), ([(None,)], "No dif_logs_table_name"), ([("  ",)], "No dif_logs_table_name"),
    ([("db_jobctl.dif_sync_log",)], "is not valid"),
])
def test_4_1_missing_or_invalid_log_table_name_means_no_table_logging(rows, expected, caplog):
    lg = logging.getLogger("v4_41")
    with caplog.at_level(logging.WARNING, logger="v4_41"):
        assert dif.get_dif_logs_table_name(_LogSpark({"select": rows}), "c.s", "saphana", "s4p", lg) is None
    assert expected in caplog.text and "not logged to a table" in caplog.text


def test_4_1_source_system_init_selects_the_new_column():
    spark = _LogSpark()
    dif.source_system_init(spark, "bi_test.db_jobctl", "saphana", "s4p", "MISC", "IntraDaily")
    query = spark.queries[0][0]
    assert "s.dif_logs_table_name" in query
    assert "dif_logs_catalog_schema" not in query and "s3bucket_log_path" not in query


def test_4_1_source_system_ddl():
    ddl = (VERSION4 / "tbl_source_system.sql").read_text(encoding="utf-8")
    assert "dif_logs_table_name STRING" in ddl and "'delta.columnMapping.mode' = 'name'" in ddl
    assert "dif_logs_catalog_schema" not in ddl and "s3bucket_log_path" not in ddl


# ---------------------------------------------------------------- 4.2: columns and DDL

def _ddl_columns():
    ddl = (VERSION4 / "tbl_dif_sync_log.sql").read_text(encoding="utf-8")
    body = ddl[ddl.index("(\n") + 2:ddl.index("\nUSING delta")]
    columns = []
    for line in body.split("\n"):
        line = re.sub(r"\s+COMMENT '.*'", "", line.strip())
        line = line[:-1] if line.endswith((",", ")")) and not line.endswith(">)") else line
        line = line[:-1] if line.endswith(">)") else line
        name, rest = line.split(" ", 1)
        nullable = not rest.endswith(" NOT NULL")
        sql_type = rest[:-len(" NOT NULL")] if not nullable else rest
        columns.append((name, sql_type, nullable))
    return ddl, columns


def test_4_2_ddl_matches_the_column_list():
    ddl, columns = _ddl_columns()
    assert columns == [tuple(c) for c in dif.SYNC_LOG_COLUMNS]
    assert "CLUSTER BY AUTO" in ddl


# Owner decisions (2026-12-22, L16): sync_rec keys that are not stored because another column holds the same value:
# the object names (split name columns), the adjusted timestamps (in filter_expression) and the read/write phase
# start and end (table_start_utc/table_end_utc; sync_time_in_minutes is kept)
DROPPED_KEYS = ["source_object_name", "target_object_name", "adjusted_target_timestamp1", "adjusted_target_timestamp2",
                "sync_start_time", "sync_end_time"]


def test_4_2_every_v3_sync_summary_key_is_a_column():
    assert [k for k in V3_SYNC_SUMMARY_KEYS if k not in COLUMN_NAMES] == DROPPED_KEYS


def test_4_2_every_sync_rec_key_is_a_column():
    assert [k for k in dif.init_sync_rec(_cfg()) if k not in COLUMN_NAMES] == DROPPED_KEYS


def test_4_2_column_order_l16():
    assert COLUMN_NAMES[:12] == ["record_type", "source_system", "source_schema", "source_table", "target_catalog",
                                 "target_schema", "target_table", "sync_status", "run_status", "failed_step", "error",
                                 "warnings"]
    assert COLUMN_NAMES[12:19] == ["records_read", "records_inserted", "records_updated", "records_deleted",
                                   "dedup_rows_deleted", "src_table_record_count", "tgt_table_record_count"]
    assert COLUMN_NAMES[19:25] == ["table_time_in_minutes", "table_start_utc", "table_end_utc", "run_time_in_minutes",
                                   "run_start_utc", "run_end_utc"]
    assert COLUMN_NAMES[-1] == "log_messages"
    assert "run_data_sync_category" in COLUMN_NAMES and "data_sync_category" not in COLUMN_NAMES
    for gone in ("dif_config_catalog_schema", "optimize_full", "tables_failed", "adjusted_target_timestamp1",
                 "adjusted_target_timestamp2", "sync_start_time", "sync_end_time"):
        assert gone not in COLUMN_NAMES, gone
    assert "job_id" in COLUMN_NAMES


def test_4_2_column_names_are_unique_and_required_columns_not_null():
    assert len(COLUMN_NAMES) == len(set(COLUMN_NAMES)) == 63      # 72 after 4.6, minus 9 columns (L16)
    assert [c[0] for c in dif.SYNC_LOG_COLUMNS if not c[2]] == ["record_type", "logged_at_utc", "run_id"]   # L16 order


def test_4_2_spark_schema_matches_the_column_list():
    pytest.importorskip("pyspark.sql.types")
    from pyspark.sql import types as T
    schema = dif.sync_log_schema()
    assert [f.name for f in schema.fields] == COLUMN_NAMES
    by_name = {f.name: f for f in schema.fields}
    assert isinstance(by_name["records_read"].dataType, T.LongType)
    assert isinstance(by_name["sync_time_in_minutes"].dataType, T.DoubleType)
    assert isinstance(by_name["warnings"].dataType, T.ArrayType)
    assert [f.name for f in by_name["log_messages"].dataType.elementType.fields] == \
        ["logged_at_utc", "level", "function", "line", "message"]
    assert by_name["record_type"].nullable is False and by_name["error"].nullable is True


# ---------------------------------------------------------------- values

def test_4_3_to_utc_datetime():
    naive = datetime(2026, 12, 21, 18, 7, 26)
    assert dif.to_utc_datetime(naive) == naive.replace(tzinfo=timezone.utc)
    assert dif.to_utc_datetime("2026-12-21T18:07:26") == naive.replace(tzinfo=timezone.utc)
    assert dif.to_utc_datetime("2026-12-21T12:07:26-06:00") == naive.replace(tzinfo=timezone.utc)
    assert dif.to_utc_datetime(None) is None and dif.to_utc_datetime("") is None
    with pytest.raises(TypeError):
        dif.to_utc_datetime(12)


@pytest.mark.parametrize("value, sql_type, expected", [
    (0, "DOUBLE", 0.0), (1.17, "DOUBLE", 1.17), ("645", "BIGINT", 645), (100, "INT", 100), (20261221182002, "STRING", "20261221182002"),
    (True, "BOOLEAN", True), (None, "DOUBLE", None), (["a", 1], "ARRAY<STRING>", ["a", "1"]),
])
def test_4_3_coerce_log_value(value, sql_type, expected):
    result = dif.coerce_log_value(value, sql_type)
    assert result == expected and type(result) is type(expected)


def test_4_3_coerce_log_messages_and_unknown_type():
    ts = datetime(2026, 12, 21, 18, 0, tzinfo=timezone.utc)
    msgs = [{"logged_at_utc": ts, "level": "INFO", "function": "f", "line": "7", "message": "m"}]
    assert dif.coerce_log_value(msgs, dif.LOG_MESSAGES_TYPE) == [(ts, "INFO", "f", 7, "m")]
    with pytest.raises(ValueError):
        dif.coerce_log_value(1, "MAP<STRING,STRING>")


def test_4_3_build_log_row_follows_column_order():
    row = dif.build_log_row({"record_type": "table", "run_id": "r1", "records_inserted": 5, "unknown_key": 1})
    assert len(row) == 63
    assert row[COLUMN_NAMES.index("record_type")] == "table"
    assert row[COLUMN_NAMES.index("records_inserted")] == 5
    assert row[COLUMN_NAMES.index("error")] is None


# ---------------------------------------------------------------- logging (L8, L11)

def test_4_3_log_lines_go_to_stdout_and_buffer_with_the_real_caller(capsys):
    lg, buffer = dif.setup_logging("INFO", "v4_setup_a")

    def sync_liquid_cluster_like():
        dif.log_message(lg, "info", "from a step")
        dif.add_sync_warning({}, lg, "a warning")
    sync_liquid_cluster_like()
    lines = buffer.take()
    assert [(m["level"], m["function"], m["message"]) for m in lines] == \
        [("INFO", "sync_liquid_cluster_like", "from a step"), ("WARNING", "sync_liquid_cluster_like", "a warning")]
    assert lines[0]["logged_at_utc"].tzinfo is timezone.utc and isinstance(lines[0]["line"], int)
    assert buffer.take() == []                                  # take() starts a new list
    out = capsys.readouterr().out
    assert "Function: sync_liquid_cluster_like" in out and "Message: from a step" in out
    assert "Function: log_message" not in out
    dif.close_logging(lg)
    assert lg.handlers == []


def test_4_3_setup_logging_reused_name_does_not_duplicate_lines(capsys):
    lg1, _ = dif.setup_logging("INFO", "v4_setup_b")
    lg2, buffer = dif.setup_logging("INFO", "v4_setup_b")
    lg2.info("once")
    assert len(lg2.handlers) == 2 and capsys.readouterr().out.count("Message: once") == 1
    assert [m["message"] for m in buffer.take()] == ["once"]
    dif.close_logging(lg2)


def test_4_3_setup_logging_invalid_level(capsys):
    assert dif.setup_logging("VERBOSE", "v4_bad") == (None, None)
    assert "Invalid logtype" in capsys.readouterr().out


def test_4_3_no_log_file_code_left():
    src = (VERSION4 / "dataIngestionFramework.py").read_text(encoding="utf-8")
    for gone in ("FileHandler", "boto3", "upload_logfile_to_s3", "parse_sync_log", "/dbfs", "s3bucket_log_path",
                 "dif_logs_catalog_schema"):
        assert gone not in src, gone


# ---------------------------------------------------------------- records

RUN_INFO = {"run_id": "r1", "source_type": "saphana", "source_system": "s4p", "run_data_sync_category": "MIS%",
            "run_data_sync_frequency": "IntraDaily", "job_id": 1, "job_run_id": 2,
            "task_run_id": 3, "run_by": "u@x"}


def test_4_3_table_record_has_sync_rec_config_and_run_values():
    sync_rec = dif.init_sync_rec(_cfg())
    sync_rec.update(records_inserted=645, dedup_rows_deleted=296, sync_status="completed")
    msgs = [{"logged_at_utc": datetime.now(timezone.utc), "level": "INFO", "function": "f", "line": 1, "message": "m"}]
    rec = dif.build_table_record(_cfg(data_sync_category="MISC"), sync_rec, RUN_INFO, msgs)
    assert rec["record_type"] == "table" and rec["log_messages"] == msgs
    kept = [k for k in V3_SYNC_SUMMARY_KEYS if k not in DROPPED_KEYS]
    assert {k: rec[k] for k in kept} == {k: sync_rec[k] for k in kept}
    assert not any(k in rec for k in DROPPED_KEYS)
    assert rec["run_data_sync_category"] == "MIS%" and rec["table_data_sync_category"] == "MISC"
    assert (rec["sync_order"], rec["source_table"], rec["target_table"], rec["liquid_cluster_expression"],
            rec["timestamp_adjustment_minutes"]) == (100, "T1", "t1", "MANDT", 1)
    assert rec["logged_at_utc"].tzinfo is timezone.utc
    assert set(rec) <= set(COLUMN_NAMES)


def test_4_3_run_record():
    start = datetime(2026, 12, 21, 18, 0, tzinfo=timezone.utc)
    rec = dif.build_run_record(RUN_INFO, "failed", start, start + timedelta(minutes=3, seconds=6), 3, ["c.s.t2"],
                               "Failed tables: c.s.t2", ["w"], [])
    assert (rec["record_type"], rec["run_status"], rec["tables_total"], rec["failed_tables"],
            rec["run_time_in_minutes"], rec["error"], rec["warnings"]) == \
        ("run", "failed", 3, ["c.s.t2"], 3.1, "Failed tables: c.s.t2", ["w"])
    assert set(rec) <= set(COLUMN_NAMES)


def test_4_3_write_appends_one_commit_with_the_schema():
    spark = _LogSpark()
    pytest.importorskip("pyspark.sql.types")
    assert dif.write_log_records(spark, "c.s.log", [{"record_type": "run", "run_id": "r", "logged_at_utc": datetime.now()},
                                                    {"record_type": "table", "run_id": "r", "logged_at_utc": datetime.now()}]) is True
    assert len(spark.saved) == 1 and spark.saved[0][0] == "c.s.log" and len(spark.saved[0][1]) == 2
    assert spark.modes == ["append"] and [f.name for f in spark.schemas[0].fields] == COLUMN_NAMES


def test_4_3_failed_write_is_a_warning(caplog):
    lg = logging.getLogger("v4_write")
    with caplog.at_level(logging.WARNING, logger="v4_write"):
        assert dif.write_log_records(_LogSpark(fail_write=True), "c.s.log", [{"record_type": "run", "run_id": "r",
                                                                              "logged_at_utc": datetime.now()}], lg) is False
    assert "Could not write 1 record(s) to the run log table c.s.log" in caplog.text


def test_4_3_no_log_table_writes_nothing():
    spark = _LogSpark()
    assert dif.write_log_records(spark, None, [{"record_type": "run"}]) is True
    assert dif.delete_old_log_records(spark, None, RUN_INFO) is True
    assert spark.saved == [] and spark.queries == []


def test_4_3_retention_deletes_only_this_runs_parameters():
    spark = _LogSpark()
    assert dif.delete_old_log_records(spark, "c.s.log", RUN_INFO) is True
    query, args = spark.queries[0]
    assert query == ("DELETE FROM c.s.log WHERE source_type = :source_type AND source_system = :source_system "
                     "AND run_data_sync_category = :run_data_sync_category "
                     "AND run_data_sync_frequency = :run_data_sync_frequency "
                     "AND logged_at_utc < current_timestamp() - INTERVAL 365 DAYS")
    assert args == {"source_type": "saphana", "source_system": "s4p", "run_data_sync_category": "MIS%",
                    "run_data_sync_frequency": "IntraDaily"}


def test_4_3_failed_retention_is_a_warning(caplog):
    lg = logging.getLogger("v4_ret")
    with caplog.at_level(logging.WARNING, logger="v4_ret"):
        assert dif.delete_old_log_records(_LogSpark(fail_sql="DELETE"), "c.s.log", RUN_INFO, lg) is False
    assert "Could not delete old records from the run log table c.s.log" in caplog.text


def test_4_3_print_run_summary(capsys):
    t = {"target_catalog": "c", "target_schema": "s"}
    dif.print_run_summary([dict(t, target_table="t1", sync_status="completed", records_inserted=5, warnings=["w1", "w2"]),
                           dict(t, target_table="t2", sync_status="failed", error="boom", warnings=[])])
    out = capsys.readouterr().out
    assert "Run summary:" in out and "c.s.t1" in out and "w1 | w2" in out and "boom" in out
    dif.print_run_summary([])
    assert "no tables were synced" in capsys.readouterr().out


# ---------------------------------------------------------------- step values in sync_rec

def test_4_3_sync_table_data_records_batches_and_utc_times(monkeypatch):
    _patch_columns(monkeypatch)
    sync_rec = dif.init_sync_rec(_sync_tbl())
    sync_rec["load_type"] = "wipeNload"
    assert dif.sync_table_data(_SyncSpark(), {"url": "x"}, _sync_tbl(), None, sync_rec, None) is True
    assert (sync_rec["batch_size"], sync_rec["batches"]) == (10, 1)
    assert datetime.fromisoformat(sync_rec["sync_start_time"]).tzinfo is not None
    assert datetime.fromisoformat(sync_rec["sync_end_time"]).utcoffset() == timedelta(0)


def test_4_3_failed_sync_table_data_names_the_step(monkeypatch):
    _patch_columns(monkeypatch)
    sync_rec = dif.init_sync_rec(_sync_tbl())
    sync_rec["load_type"] = "wipeNload"
    assert dif.sync_table_data(_SyncSpark(fail_truncate=True), {"url": "x"}, _sync_tbl(), None, sync_rec, None) is False
    assert sync_rec["failed_step"] == "truncate target table"


def test_4_3_housekeeping_records_times_and_full_flag():
    spark = _LogSpark({"select 1": [(1,)]})
    tbl = SimpleNamespace(target_catalog="c", target_schema="s", target_table="t1",
                          target_table_exists_query="select 1 from x where t = '{target_table}'")
    sync_rec = {"cluster_keys_changed": True}
    assert dif.vacuum_and_optimize(spark, tbl, None, sync_rec) is True
    assert "optimize_full" not in sync_rec       # equalled cluster_keys_changed; not recorded
    assert isinstance(sync_rec["optimize_time_in_minutes"], float) and isinstance(sync_rec["vacuum_time_in_minutes"], float)
    assert [q for q, _ in spark.queries if q.startswith(("OPTIMIZE", "VACUUM"))] == ["OPTIMIZE c.s.t1 FULL", "VACUUM c.s.t1"]


# ---------------------------------------------------------------- sync_sap_data_to_raw

def _patch_run(monkeypatch, tables, failing=(), log_table="c.s.dif_sync_log", secret_error=None):
    events, written, deleted = [], [], []
    monkeypatch.setattr(dif, "get_run_context", lambda spark: {"job_id": 11, "job_run_id": 22, "task_run_id": 33,
                                                               "run_by": "u@x"})
    monkeypatch.setattr(dif, "get_dif_logs_table_name", lambda *a, **k: log_table)

    def secret(scope):
        if secret_error:
            raise RuntimeError(secret_error)
        return {"url": "x"}
    monkeypatch.setattr(dif, "get_source_system_option", secret)
    monkeypatch.setattr(dif, "source_system_init", lambda *a: tables)

    def load(spark, jdbc, tbl, sync_rec, lg):
        events.append(("load", tbl.target_table))
        dif.log_message(lg, "info", f"loading {tbl.target_table}")
        if tbl.target_table in failing:
            sync_rec["error"], sync_rec["failed_step"] = "sync table data (truncate target table): boom", "truncate target table"
            return False
        sync_rec["records_inserted"] = 7
        return True
    monkeypatch.setattr(dif, "load_data_from_source_system", load)

    def housekeeping(spark, tbl, lg, sync_rec):
        events.append(("housekeeping", tbl.target_table))
        sync_rec["optimize_time_in_minutes"] = 0.5
        return tbl.target_table != "hk_fails"
    monkeypatch.setattr(dif, "vacuum_and_optimize", housekeeping)
    monkeypatch.setattr(dif, "describe_clustering", lambda *a, **k: "AUTO")

    def write(spark, table, records, lg=None):
        events.extend(("write", r["record_type"], r.get("target_table")) for r in records)
        written.extend(dict(r, _log_table=table) for r in records)
        return True
    monkeypatch.setattr(dif, "write_log_records", write)

    def delete(spark, table, run_info, lg=None):
        events.append(("delete",))
        deleted.append((table, {k: run_info[k] for k in ("source_type", "source_system", "run_data_sync_category",
                                                          "run_data_sync_frequency")}))
        return True
    monkeypatch.setattr(dif, "delete_old_log_records", delete)
    return events, written, deleted


def test_4_3_one_table_record_per_table_after_housekeeping_then_the_run_record(monkeypatch, capsys):
    events, written, deleted = _patch_run(monkeypatch, [_cfg("t1"), _cfg("t2"), _cfg("t3")], failing={"t2"})
    assert dif.sync_sap_data_to_raw(None, "c.s", "saphana", "s4p", "MISC", "IntraDaily") is False
    assert events == [("load", "t1"), ("housekeeping", "t1"), ("write", "table", "t1"),
                      ("load", "t2"), ("write", "table", "t2"),
                      ("load", "t3"), ("housekeeping", "t3"), ("write", "table", "t3"),
                      ("write", "run", None), ("delete",)]
    t1, t2, t3, run = written
    assert len({r["run_id"] for r in written}) == 1
    assert (t1["sync_status"], t1["records_inserted"], t1["optimize_time_in_minutes"], t1["clustering_after"]) == \
        ("completed", 7, 0.5, "AUTO")
    assert (t2["sync_status"], t2["failed_step"], t2["clustering_after"]) == ("failed", "truncate target table", None)
    assert t1["table_start_utc"] <= t1["table_end_utc"] and isinstance(t1["table_time_in_minutes"], float)
    assert (t1["job_id"], t1["job_run_id"], t1["task_run_id"], t1["run_by"]) == (11, 22, 33, "u@x")
    # each table record holds only its own lines; the run record holds the lines outside the tables
    assert [m["message"] for m in t2["log_messages"]][:2] == ["Sync started for table: c.s.t2", "loading t2"]
    assert not any("t1" in m["message"] or "t3" in m["message"] for m in t2["log_messages"])
    run_lines = [m["message"] for m in run["log_messages"]]
    assert any(l.startswith("Data sync started") for l in run_lines) and not any("loading" in l for l in run_lines)
    assert (run["run_status"], run["tables_total"], run["failed_tables"], run["error"]) == \
        ("failed", 3, ["c.s.t2"], "Failed tables: c.s.t2")
    assert deleted == [("c.s.dif_sync_log", {"source_type": "saphana", "source_system": "s4p",
                                             "run_data_sync_category": "MISC", "run_data_sync_frequency": "IntraDaily"})]
    out = capsys.readouterr().out
    assert "Run summary:" in out and "Sync started for table: c.s.t3" in out


def test_4_3_completed_run(monkeypatch):
    events, written, _ = _patch_run(monkeypatch, [_cfg("t1")])
    assert dif.sync_sap_data_to_raw(None, "c.s", "saphana", "s4p", "MISC", "IntraDaily") is True
    assert (written[-1]["run_status"], written[-1]["error"], written[-1]["failed_tables"]) == ("completed", None, [])


def test_4_3_housekeeping_failure_is_a_table_warning(monkeypatch):
    _, written, _ = _patch_run(monkeypatch, [_cfg("hk_fails")])
    assert dif.sync_sap_data_to_raw(None, "c.s", "saphana", "s4p", "MISC", "IntraDaily") is True
    assert written[0]["sync_status"] == "completed"
    assert written[0]["warnings"] == ["Housekeeping (OPTIMIZE/VACUUM) did not complete for table: c.s.hk_fails "
                                      "(see log_messages)."]


def test_4_3_invalid_computed_column_gets_a_failed_table_record(monkeypatch):
    events, written, _ = _patch_run(monkeypatch, [_cfg("t1", computed_column="{not json"), _cfg("t2")])
    assert dif.sync_sap_data_to_raw(None, "c.s", "saphana", "s4p", "MISC", "IntraDaily") is False
    assert ("load", "t1") not in events
    assert (written[0]["target_table"], written[0]["sync_status"], written[0]["failed_step"], written[0]["error"]) == \
        ("t1", "failed", "validate computed_column", "Invalid computed_column JSON")


@pytest.mark.parametrize("case, kwargs, error", [
    ("no tables", {"tables": []}, "No tables found for synchronization."),
    ("missing secret", {"tables": [None], "secret_error": "Secret does not exist with scope: saphana-s4p"},
     "Error during sync process: Secret does not exist with scope: saphana-s4p"),
    ("invalid audit_columns", {"tables": [None]}, "Invalid source_system.audit_columns"),
    ("duplicate rows", {"tables": [None, None]}, "Duplicate config rows"),
])
def test_4_3_run_record_when_the_run_stops_before_any_table(monkeypatch, case, kwargs, error):
    tables = kwargs.pop("tables")
    if case == "invalid audit_columns":
        tables = [_cfg("t1", audit_columns="[]")]
    elif case == "duplicate rows":
        tables = [_cfg("t1"), _cfg("t1")]
    elif tables == [None]:
        tables = [_cfg("t1")]
    events, written, deleted = _patch_run(monkeypatch, tables, **kwargs)
    assert dif.sync_sap_data_to_raw(None, "c.s", "saphana", "s4p", "MISC", "IntraDaily") is False
    assert [e for e in events if e[0] == "load"] == []
    assert len(written) == 1 and written[0]["record_type"] == "run" and written[0]["run_status"] == "failed"
    assert written[0]["error"].startswith(error)
    assert written[0]["tables_total"] == (0 if case in ("no tables", "missing secret") else len(tables))
    assert len(deleted) == 1


def test_4_3_invalid_parameters_are_only_reported_in_the_output(monkeypatch, capsys):
    events, written, deleted = _patch_run(monkeypatch, [_cfg("t1")])
    looked_up = []
    monkeypatch.setattr(dif, "get_dif_logs_table_name", lambda *a, **k: looked_up.append(1) or "c.s.log")
    assert dif.sync_sap_data_to_raw(None, "c.s", "saphana", "s4p", "MISC'; --", "IntraDaily") is False
    assert looked_up == [] and [e for e in events if e[0] == "load"] == []
    # the config cannot be read, so no log table is known: the run record goes nowhere
    assert [(r["record_type"], r["_log_table"]) for r in written] == [("run", None)]
    assert deleted == [(None, {"source_type": "saphana", "source_system": "s4p", "run_data_sync_category": "MISC'; --",
                               "run_data_sync_frequency": "IntraDaily"})]
    assert "Invalid run parameter(s): data_sync_category" in capsys.readouterr().out


def test_4_3_no_log_table_still_syncs(monkeypatch):
    _, written, _ = _patch_run(monkeypatch, [_cfg("t1")], log_table=None)
    assert dif.sync_sap_data_to_raw(None, "c.s", "saphana", "s4p", "MISC", "IntraDaily") is True
    assert [(r["record_type"], r["_log_table"]) for r in written] == [("table", None), ("run", None)]


def test_4_3_failed_record_write_is_a_run_warning(monkeypatch):
    _, written, _ = _patch_run(monkeypatch, [_cfg("t1")])
    real_records = []

    def write(spark, table, records, lg=None):
        real_records.extend(records)
        return records[0]["record_type"] == "run"              # the table record fails, the run record works
    monkeypatch.setattr(dif, "write_log_records", write)
    assert dif.sync_sap_data_to_raw(None, "c.s", "saphana", "s4p", "MISC", "IntraDaily") is True
    assert real_records[-1]["warnings"] == ["The record of table c.s.t1 was not written to the run log table."]


def test_4_3_post_sync_sql_values(monkeypatch):
    monkeypatch.setattr(dif, "get_latest_table_version", lambda *a, **k: 10)
    monkeypatch.setattr(dif, "get_latest_table_operation",
                        lambda *a, **k: {"version": 11, "operation": "DELETE", "operationMetrics": {"numDeletedRows": "4"}})
    spark = _LogSpark()
    sync_rec = {}
    tbl = SimpleNamespace(target_catalog="c", target_schema="s", target_table="bkpf", post_sync_sql="DELETE FROM c.s.bseg")
    assert dif.run_post_sync_sql(spark, tbl, None, sync_rec) is True
    assert (sync_rec["post_sync_sql_operation"], sync_rec["post_sync_sql_rows"]) == ("DELETE", 4)
    assert isinstance(sync_rec["post_sync_sql_time_in_minutes"], float)

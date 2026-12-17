"""
Unit tests for fix-plan items
  5.15 backslashes (and both quote characters) escaped in table and column comments
  5.16 the dead special_character_substitution check removed from sync_sap_data_to_raw
Run: uv run --no-project --with pytest --with pandas pytest tests/unit -q
"""
import json
import re
from types import SimpleNamespace

import pytest

import dataIngestionFramework as dif
from test_batch5_9_to_5_13 import _tbl as _cfg_row


def _unescape(literal_body: str) -> str:
    """Decode the body of a Spark SQL string literal (default parser: a backslash escapes the next character)."""
    return re.sub(r"\\(.)", lambda m: m.group(1), literal_body)


class _FakeSpark:
    def __init__(self):
        self.sql_queries = []

    def sql(self, query, args=None):
        self.sql_queries.append(query)
        return SimpleNamespace(first=lambda: None, collect=lambda: [], head=lambda n=1: [])


def _tbl(**extra):
    base = dict(source_system="s4p", source_schema="SAPHANADB", source_table="TJ30", target_catalog="c",
                target_schema="s", target_table="tj30", computed_column=None, audit_columns=None,
                source_table_comment_query="select ddtext from {source_schema}.DD02T where tabname = '{source_table}'")
    base.update(extra)
    return SimpleNamespace(**base)


TEXTS = ["plain", "it's", 'say "hi"', "C:\\temp\\new", "ends with \\", "\\'", "mix \\ ' \" \\\\ end"]


# ---------------------------------------------------------------- 5.15: escaping

@pytest.mark.parametrize("text", TEXTS)
def test_5_15_escape_round_trips(text):
    escaped = dif.escape_sql_string(text)
    assert _unescape(escaped) == text
    # in single or double quotes the escaped text is exactly one string literal (no quote ends it early)
    assert re.fullmatch(r"'(?:[^'\\]|\\.)*'", f"'{escaped}'")
    assert re.fullmatch(r'"(?:[^"\\]|\\.)*"', f'"{escaped}"')


def test_5_15_escape_none_is_empty():
    assert dif.escape_sql_string(None) == ""


def test_5_15_create_table_column_comments_escaped(monkeypatch):
    spark = _FakeSpark()
    monkeypatch.setattr(dif, "set_target_table_properties", lambda *a, **k: True)
    cols = [SimpleNamespace(src_column_name="A", tgt_data_type="string", tgt_null_status="NOT NULL",
                            src_column_comment="ends with \\"),
            SimpleNamespace(src_column_name="B", tgt_data_type="int", tgt_null_status="",
                            src_column_comment="it's \"x\" C:\\t"),
            SimpleNamespace(src_column_name="C", tgt_data_type="int", tgt_null_status="", src_column_comment=None)]
    df_src = SimpleNamespace(collect=lambda: cols)
    assert dif.create_target_table(spark, _tbl(), df_src, None) is True
    ddl = spark.sql_queries[0]
    bodies = re.findall(r"COMMENT '((?:[^'\\]|\\.)*)'", ddl)
    assert [_unescape(b) for b in bodies] == ["ends with \\", "it's \"x\" C:\\t", ""]


def test_5_15_table_comment_escaped(monkeypatch):
    spark = _FakeSpark()
    comment = "Doc header \\ it's"
    real_exec = dif.exec_query

    def fake_exec(dif_spark, jdbc_option, query_str, lg=None, raise_on_error=False, args=None):
        if jdbc_option:
            return SimpleNamespace(first=lambda: (comment,))
        return real_exec(dif_spark, jdbc_option, query_str, lg, raise_on_error, args)
    monkeypatch.setattr(dif, "exec_query", fake_exec)
    assert dif.add_target_table_comments(spark, {"url": "x"}, _tbl(), None) is True
    body = re.search(r"'comment' = '((?:[^'\\]|\\.)*)'", spark.sql_queries[-1]).group(1)
    assert _unescape(body) == comment


def test_5_15_added_column_comment_escaped():
    spark = _FakeSpark()
    spec = [{"dml_action": "insert", "tgt_column": "zdtim_created_utc", "tgt_column_type": "timestamp",
             "tgt_column_comment": "created \\ \"UTC\" it's"}]
    assert dif.add_additional_columns(spark, _tbl(audit_columns=json.dumps(spec)), "audit columns", None) is True
    add = [q for q in spark.sql_queries if "ADD COLUMN" in q][0]
    body = re.search(r'COMMENT "((?:[^"\\]|\\.)*)"', add).group(1)
    assert _unescape(body) == "created \\ \"UTC\" it's"


# ---------------------------------------------------------------- 5.16: special_character_substitution check removed

def test_5_16_special_character_substitution_not_checked(monkeypatch, tmp_path):
    attempted = []
    real_setup = dif.setup_logging
    monkeypatch.setattr(dif, "get_source_system_option", lambda scope: {"url": "x"})
    monkeypatch.setattr(dif, "source_system_init",
                        lambda *a: [_cfg_row("tj30", special_character_substitution="{not json")])
    monkeypatch.setattr(dif, "setup_logging",
                        lambda logtype, prefix, log_dir, fq: real_setup(logtype, f"{prefix}_{tmp_path.name}",
                                                                        str(tmp_path), str(tmp_path / "run.log")))
    monkeypatch.setattr(dif, "upload_logfile_to_s3", lambda *a, **k: None)
    monkeypatch.setattr(dif, "load_data_from_source_system", lambda *a, **k: attempted.append(a[2].target_table) or True)
    monkeypatch.setattr(dif, "vacuum_and_optimize", lambda *a, **k: True)
    assert dif.sync_sap_data_to_raw(None, "c.s", "saphana", "s4p", "MISC", "IntraDaily") is True
    assert attempted == ["tj30"]
    assert "special_character_substitution" not in (tmp_path / "run.log").read_text(encoding="utf-8")


def test_5_16_no_reference_left_in_module():
    source = open(dif.__file__, encoding="utf-8").read()
    assert "special_character_substitution" not in source

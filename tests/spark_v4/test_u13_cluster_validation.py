"""
Item 3.5 on real PySpark (U13): get_table_column_types returns the DataType.typeName() values that
validate_cluster_columns expects, for every Spark type the HANA type mapping produces, and sync_liquid_cluster
on a local Delta table applies a valid list and records an invalid one in sync_rec["warnings"].
"""
from types import SimpleNamespace

import dataIngestionFramework as dif

SCHEMA = ("MANDT string, `/PRA/DOC_NO` string, GJAHR decimal(4,0), WRBTR decimal(23,4), ERDAT date, "
          "CPUTM timestamp, NTZ timestamp_ntz, BUZEI int, BIG bigint, SMALL smallint, TINY tinyint, "
          "F float, D double, RAW binary, FLAG boolean, ARR array<string>")


def test_u13_column_types_from_a_real_schema(spark):
    spark.createDataFrame([], SCHEMA).createOrReplaceTempView("dif_cluster_types")
    types = dif.get_table_column_types(spark, "dif_cluster_types")
    assert types == {"MANDT": "string", "/PRA/DOC_NO": "string", "GJAHR": "decimal", "WRBTR": "decimal",
                     "ERDAT": "date", "CPUTM": "timestamp", "NTZ": "timestamp_ntz", "BUZEI": "integer",
                     "BIG": "long", "SMALL": "short", "TINY": "byte", "F": "float", "D": "double",
                     "RAW": "binary", "FLAG": "boolean", "ARR": "array"}
    assert dif.validate_cluster_columns("mandt, `/PRA/DOC_NO`, GJAHR, CPUTM", types) == []
    assert dif.validate_cluster_columns("NTZ, BIG, SMALL, TINY", types) == []
    assert dif.validate_cluster_columns("F, D, ERDAT, WRBTR", types) == []
    assert dif.validate_cluster_columns("RAW, FLAG, ARR", types) == [
        "type not supported for a clustering key: RAW (binary), FLAG (boolean), ARR (array)"]


def test_u13_sync_liquid_cluster_on_local_delta(delta_spark):
    spark = delta_spark
    spark.sql("DROP TABLE IF EXISTS dif_cluster_validation")
    spark.sql("CREATE TABLE dif_cluster_validation (MANDT string, STSMA string, RAW binary) USING delta "
              "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
    try:
        tbl = lambda expr: SimpleNamespace(target_catalog="spark_catalog", target_schema="default",
                                           target_table="dif_cluster_validation", liquid_cluster_expression=expr)
        rec = dif.init_sync_rec(SimpleNamespace(source_system="s", source_schema="S", source_table="T",
                                                target_catalog="spark_catalog", target_schema="default",
                                                target_table="dif_cluster_validation"))
        assert dif.sync_liquid_cluster(spark, tbl("MANDT, NOPE"), None, None, rec) is False
        assert dif.sync_liquid_cluster(spark, tbl("MANDT, RAW"), None, None, rec) is False
        assert [w.split(" is not valid: ")[1] for w in rec["warnings"]] == [
            "not a column of the table: NOPE. Fix the config row.",
            "type not supported for a clustering key: RAW (binary). Fix the config row."]
        assert rec["cluster_keys_changed"] is False

        rec_ok = {"cluster_keys_changed": False, "warnings": []}
        assert dif.sync_liquid_cluster(spark, tbl("mandt, STSMA"), None, None, rec_ok) is True
        assert rec_ok == {"cluster_keys_changed": True, "warnings": []}
        assert dif.get_table_clustering(spark, "spark_catalog.default.dif_cluster_validation")[1] == ["MANDT", "STSMA"]
    finally:
        spark.sql("DROP TABLE IF EXISTS dif_cluster_validation")

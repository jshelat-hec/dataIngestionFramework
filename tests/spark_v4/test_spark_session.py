"""The local Spark session starts and the module imports against real PySpark (U13)."""
import dataIngestionFramework as dif


def test_u13_local_spark_runs_a_join(spark):
    left = spark.createDataFrame([("A", 1), ("B", 2)], "k string, v int")
    right = spark.createDataFrame([("A", "x")], "k string, w string")
    rows = sorted(left.join(right, "k", "left").collect(), key=lambda r: r.k)
    assert [(r.k, r.v, r.w) for r in rows] == [("A", 1, "x"), ("B", 2, None)]


def test_u13_module_uses_real_pyspark():
    import pyspark.sql.functions as F
    assert dif.func is F

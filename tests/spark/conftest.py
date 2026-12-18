"""
Local PySpark tests for version3/dataIngestionFramework.py (fix plan U13).

These tests run the module's DataFrame functions on a real local Spark session (local[1]); only the external
systems are replaced: exec_query returns small DataFrames shaped like the HANA and information_schema query
results. They are kept apart from tests/unit, which run without Java.

Run (PowerShell, from the repo root):
    uv run --no-project --with "pyspark>=4.0,<4.1" --with pytest --with pandas pytest tests/spark -q

Java: PySpark 4.0 needs Java 17 or 21. JAVA_HOME is set for this test run only, from DIF_SPARK_JAVA_HOME if set,
else from the newest JDK 21 or 17 under C:\\Program Files\\Eclipse Adoptium. SPARK_HOME is cleared for this run so
the Spark bundled with pyspark is used. The machine's environment variables are not changed.
"""
import glob
import os
import sys
import types


def _pick_java_home():
    explicit = os.environ.get("DIF_SPARK_JAVA_HOME")
    if explicit:
        return explicit
    for pattern in (r"C:\Program Files\Eclipse Adoptium\jdk-21*", r"C:\Program Files\Eclipse Adoptium\jdk-17*"):
        found = sorted(glob.glob(pattern))
        if found:
            return found[-1]
    return None


_java_home = _pick_java_home()
if _java_home:
    os.environ["JAVA_HOME"] = _java_home
    os.environ["PATH"] = os.path.join(_java_home, "bin") + os.pathsep + os.environ.get("PATH", "")
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
# Use the Spark bundled with the pyspark package. A SPARK_HOME for another Spark version (this machine has
# c:\spark\spark-3.5.1-...) makes pyspark 4 start the wrong jars ("'JavaPackage' object is not callable").
# Only this test process is affected; HADOOP_HOME (winutils) is kept.
os.environ.pop("SPARK_HOME", None)


def _ensure_module(name, **attrs):
    """Register a stand-in module only when the real package is not installed."""
    try:
        __import__(name)
        return
    except Exception:
        pass
    parts = name.split(".")
    for i in range(1, len(parts) + 1):
        mod_name = ".".join(parts[:i])
        if mod_name not in sys.modules:
            sys.modules[mod_name] = types.ModuleType(mod_name)
        if i > 1:
            setattr(sys.modules[".".join(parts[:i - 1])], parts[i - 1], sys.modules[mod_name])
    for key, value in attrs.items():
        setattr(sys.modules[name], key, value)


class _Placeholder:
    """Stands in for DeltaTable; the functions under test do not use it."""


# pyspark is real here; Delta, dbutils and boto3 are not needed by the functions under test
_ensure_module("delta.tables", DeltaTable=_Placeholder)
_ensure_module("databricks.sdk.runtime", dbutils=None)
_ensure_module("boto3", client=lambda *a, **k: None)

VERSION3_DIR = os.environ.get("DIF_MODULE_DIR") or \
    os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "version3"))
if VERSION3_DIR not in sys.path:
    sys.path.insert(0, VERSION3_DIR)

import pytest  # noqa: E402

pytest.importorskip("pyspark")


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    session = (SparkSession.builder.master("local[1]").appName("dif-version3-spark-tests")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.shuffle.partitions", "1")
               .config("spark.driver.host", "127.0.0.1")
               .config("spark.driver.bindAddress", "127.0.0.1")
               .getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()

"""
Local PySpark tests for version4/dataIngestionFramework.py (copied from tests/spark, version 3 fix plan U13).

These tests run the module's DataFrame functions on a real local Spark session (local[1]); only the external
systems are replaced: exec_query returns small DataFrames shaped like the HANA and information_schema query
results. They are kept apart from tests/unit, which run without Java.

Run (PowerShell, from the repo root):
    uv run --no-project --with "pyspark>=4.0,<4.1" --with "delta-spark>=4.0,<4.1" --with pytest --with pandas pytest tests/spark -q
Without delta-spark the local Delta de-dup tests are skipped; the rest run. On Windows they are also skipped
when Hadoop's native hadoop.dll is missing (Delta fails with UnsatisfiedLinkError NativeIO$Windows.access0);
winutils.exe alone is not enough. On Linux or macOS no native library is needed.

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

MODULE_DIR = os.environ.get("DIF_MODULE_DIR") or \
    os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "version4"))
if MODULE_DIR not in sys.path:
    sys.path.insert(0, MODULE_DIR)

import pytest  # noqa: E402

pytest.importorskip("pyspark")


def _delta_available():
    try:
        import delta  # noqa: F401  (delta-spark, not the stand-in)
        return hasattr(delta, "configure_spark_with_delta_pip")
    except Exception:
        return False


def _windows_hadoop_native_missing():
    # Delta lists table files through Hadoop's local file system, which on Windows calls the native library
    # hadoop.dll (NativeIO$Windows.access0). winutils.exe alone is not enough.
    if os.name != "nt":
        return False
    dirs = [os.path.join(os.environ.get("HADOOP_HOME", ""), "bin")] + os.environ.get("PATH", "").split(os.pathsep)
    return not any(os.path.isfile(os.path.join(d, "hadoop.dll")) for d in dirs if d)


DELTA_INSTALLED = _delta_available()
DELTA_BLOCKED = DELTA_INSTALLED and _windows_hadoop_native_missing()
DELTA = DELTA_INSTALLED and not DELTA_BLOCKED


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    from pyspark.sql import SparkSession
    builder = (SparkSession.builder.master("local[1]").appName("dif-version4-spark-tests")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.shuffle.partitions", "1")
               .config("spark.driver.host", "127.0.0.1")
               .config("spark.driver.bindAddress", "127.0.0.1")
               .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse"))))
    if DELTA:
        # local Delta tables for the de-dup tests; the Delta jars are fetched from Maven on first use
        from delta import configure_spark_with_delta_pip
        builder = configure_spark_with_delta_pip(
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                   .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def delta_spark(spark):
    """The session, for tests that need Delta tables; skipped when delta-spark is not installed."""
    if DELTA_BLOCKED:
        pytest.skip("Delta needs Hadoop's Windows native library: hadoop.dll not found in %HADOOP_HOME%\\bin or "
                    "on PATH (winutils.exe alone is not enough)")
    if not DELTA:
        pytest.skip("delta-spark not installed; run with --with \"delta-spark>=4.0,<4.1\"")
    return spark

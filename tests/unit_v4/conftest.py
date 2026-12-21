"""
Local unit-test setup for version4/dataIngestionFramework.py (copied from tests/unit, version 3).

The module imports pyspark, delta, databricks.sdk.runtime and boto3 at import time. Those
are not needed by the pure-Python functions under test, so lightweight stand-ins are
registered when the real packages are not installed. pandas must be installed.
"""
import os
import sys
import types


def _ensure_module(name: str, **attrs):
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
    """Stands in for Spark classes used only in type hints."""


_ensure_module("pyspark.sql", Row=_Placeholder, DataFrame=_Placeholder, SparkSession=_Placeholder,
               Column=_Placeholder, functions=types.ModuleType("pyspark.sql.functions"))
_ensure_module("delta.tables", DeltaTable=_Placeholder)
_ensure_module("databricks.sdk.runtime", dbutils=None)
_ensure_module("boto3", client=lambda *a, **k: None)

# DIF_MODULE_DIR lets the same tests run against another copy of the module (for example the baseline).
MODULE_DIR = os.environ.get("DIF_MODULE_DIR") or \
    os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "version4"))
if MODULE_DIR not in sys.path:
    sys.path.insert(0, MODULE_DIR)

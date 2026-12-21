"""
Helpers for the version 4 unit tests (tests/unit_v4).

Version 4 writes no log file (plan L8). Tests copied from version 3 that read the run's log text use
logging_with_file: it wraps the real setup_logging and also writes the lines to tmp_path/run.log, so the
assertions on the log text stay the same. close_logging in sync_sap_data_to_raw closes the extra handler.
"""
import logging


def logging_with_file(real_setup, tmp_path):
    def setup(logtype, logger_name):
        lg, buffer = real_setup(logtype, logger_name)
        if lg is not None:
            handler = logging.FileHandler(str(tmp_path / "run.log"), mode="a", encoding="utf-8")
            handler.setFormatter(logging.Formatter(
                'Datetime: %(asctime)s | Level: %(levelname)s | Function: %(funcName)s | Line#: %(lineno)d | Message: %(message)s'))
            lg.addHandler(handler)
        return lg, buffer
    return setup


def json_after(text, label):
    """The JSON object that follows label in text (the version 3 parser helper, removed in version 4)."""
    import json
    start = text.find(label)
    if start < 0:
        return None
    brace = text.find("{", start + len(label))
    if brace < 0:
        return None
    try:
        obj, _ = json.JSONDecoder().raw_decode(text[brace:])
        return obj
    except json.JSONDecodeError:
        return None

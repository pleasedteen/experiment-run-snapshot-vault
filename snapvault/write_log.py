"""Compatibility alias for :mod:`snapvault.writelog`."""
from .writelog import *  # noqa: F401,F403
from .writelog import import_write_log, parse_log_bytes, parse_log_path

__all__ = ["import_write_log", "parse_log_bytes", "parse_log_path"]

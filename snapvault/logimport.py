"""Compatibility alias for :mod:`snapvault.writelog`."""
from .writelog import (
    Batch,
    ImportLogResult,
    ImageState,
    WriteLog,
    WriteRecord,
    apply_batch_writes,
    import_base_image,
    import_log,
    import_write_log,
    parse_log_path,
    parse_log_bytes,
    publish_base_image,
)

__all__ = [
    "Batch",
    "ImportLogResult",
    "ImageState",
    "WriteLog",
    "WriteRecord",
    "apply_batch_writes",
    "import_base_image",
    "import_log",
    "import_write_log",
    "parse_log_path",
    "parse_log_bytes",
    "publish_base_image",
]

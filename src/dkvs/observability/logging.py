"""
Structured Logging Support.

Provides a unified logger factory that emits either JSON lines (when DKVS_LOG_JSON=1)
or standard human-readable console logs. JSON logging is essential for production
log aggregators (ELK, Loki, Datadog) to parse timestamps, levels, service names,
and request tracing IDs without fragile regex parsing.
"""

from __future__ import annotations

import json
import logging
import os
import sys
import time
from typing import Any


class JsonFormatter(logging.Formatter):
    """
    Formats log records as single-line JSON objects.
    Ensures safe serialization of timestamps, exceptions, and extra attributes.
    """

    def __init__(self, service_name: str) -> None:
        super().__init__()
        self.service_name = service_name

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": time.time(),
            "level": record.levelname,
            "service": self.service_name,
            "msg": record.getMessage(),
            "logger": record.name,
        }
        if hasattr(record, "request_id") and record.request_id:
            payload["request_id"] = record.request_id
        if record.exc_info:
            payload["exc_info"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def setup_logging(service: str, level: int = logging.INFO) -> logging.Logger:
    """
    Initialize and configure a logger instance for the given service.

    If environment variable `DKVS_LOG_JSON=1` (or true/yes), configures JSON formatting
    to stderr. Otherwise, configures standard human-readable formatting.
    Idempotent: if handlers are already attached to the logger, returns immediately.
    """
    log = logging.getLogger(service)
    if log.handlers:
        return log
    log.setLevel(level)
    handler = logging.StreamHandler(sys.stderr)
    if os.environ.get("DKVS_LOG_JSON", "").lower() in ("1", "true", "yes"):
        handler.setFormatter(JsonFormatter(service_name=service))
    else:
        handler.setFormatter(
            logging.Formatter(f"%(asctime)s [{service}] %(levelname)s %(message)s")
        )
    log.addHandler(handler)
    return log

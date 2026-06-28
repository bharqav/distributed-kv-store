"""Structured logging: optional JSON lines for log aggregation (ELK, Loki, etc.)."""

from __future__ import annotations

import json
import logging
import os
import sys
import time
from typing import Any


def setup_logging(service: str, level: int = logging.INFO) -> logging.Logger:
    """
    If DKVS_LOG_JSON=1, emit one JSON object per line on stderr.
    Otherwise use a plain human-readable format.
    """
    log = logging.getLogger(service)
    if log.handlers:
        return log
    log.setLevel(level)
    h = logging.StreamHandler(sys.stderr)
    if os.environ.get("DKVS_LOG_JSON", "").lower() in ("1", "true", "yes"):

        class JsonFormatter(logging.Formatter):
            def format(self, record: logging.LogRecord) -> str:
                payload: dict[str, Any] = {
                    "ts": time.time(),
                    "level": record.levelname,
                    "service": service,
                    "msg": record.getMessage(),
                    "logger": record.name,
                }
                if record.exc_info:
                    payload["exc_info"] = self.formatException(record.exc_info)
                return json.dumps(payload, default=str)

        h.setFormatter(JsonFormatter())
    else:
        h.setFormatter(logging.Formatter(f"%(asctime)s [{service}] %(levelname)s %(message)s"))
    log.addHandler(h)
    return log

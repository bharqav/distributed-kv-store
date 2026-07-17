"""
TLS SSLContext Configuration Helper.

Loads PEM certificate (`DKVS_TLS_CERT`) and private key (`DKVS_TLS_KEY`) when set,
returning a pre-configured `SSLContext` for wrapping standard library socket handlers.
"""

from __future__ import annotations

import os
import ssl
from pathlib import Path

from dkvs.exceptions import ConfigurationError


def load_server_ssl_context() -> ssl.SSLContext | None:
    """
    Load a server `ssl.SSLContext` if `DKVS_TLS_CERT` and `DKVS_TLS_KEY` are configured.
    Returns None if neither variable is set (enabling plain HTTP).
    Raises `ConfigurationError` if configured file paths do not exist.
    """
    cert = os.environ.get("DKVS_TLS_CERT", "").strip()
    key = os.environ.get("DKVS_TLS_KEY", "").strip()
    if not cert or not key:
        return None
    if not Path(cert).is_file() or not Path(key).is_file():
        raise ConfigurationError(f"TLS certificate or key not found: cert={cert} key={key}")
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(certfile=cert, keyfile=key)
    return ctx

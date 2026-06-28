"""Optional TLS for stdlib HTTP servers (demo / small deployments)."""

from __future__ import annotations

import os
import ssl
from pathlib import Path


def load_server_ssl_context() -> ssl.SSLContext | None:
    """
    If DKVS_TLS_CERT and DKVS_TLS_KEY are set to PEM file paths, return a server SSLContext.
    Otherwise return None (plain HTTP).
    """
    cert = os.environ.get("DKVS_TLS_CERT", "").strip()
    key = os.environ.get("DKVS_TLS_KEY", "").strip()
    if not cert or not key:
        return None
    if not Path(cert).is_file() or not Path(key).is_file():
        raise FileNotFoundError(f"TLS files not found: cert={cert} key={key}")
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(certfile=cert, keyfile=key)
    return ctx

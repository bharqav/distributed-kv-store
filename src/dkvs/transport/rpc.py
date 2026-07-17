"""
Resilient HTTP JSON RPC Client Helper.

Provides unified HTTP request execution with automatic JSON serialization/deserialization,
timeout enforcement, and `X-Request-ID` propagation across inter-node boundaries.
"""

from __future__ import annotations

import json
from http import HTTPStatus
from typing import Any
from urllib import error, request


def http_json_request(
    method: str,
    url: str,
    payload: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout: float = 2.0,
) -> tuple[int, dict[str, Any] | None]:
    """
    Execute an HTTP request with JSON payload and return `(http_status, response_dict)`.
    If request fails due to network or timeout, returns `(BAD_GATEWAY, None)`.
    """
    req_headers = dict(headers or {})
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        req_headers["Content-Type"] = "application/json"

    req = request.Request(url=url, data=data, headers=req_headers, method=method)
    try:
        with request.urlopen(req, timeout=timeout) as response:
            raw = response.read().decode("utf-8")
            body = json.loads(raw) if raw else {}
            return response.status, body
    except error.HTTPError as exc:
        raw = exc.read().decode("utf-8")
        try:
            body = json.loads(raw) if raw else {}
            return exc.code, body
        except json.JSONDecodeError:
            return exc.code, {"error": raw}
    except (error.URLError, TimeoutError, OSError):
        return HTTPStatus.BAD_GATEWAY, None

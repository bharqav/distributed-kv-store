"""
Python SDK Client (`DKVSClient`).

Provides a clean, ergonomic Python client interface for communicating with DKVS
coordinators or storage nodes. Handles connection timeouts, `X-Api-Key` authentication,
and structured exception mapping.
"""

from __future__ import annotations

import json
from http import HTTPStatus
from typing import Any
from urllib import error, request

from dkvs.exceptions import DKVSError, KeyNotFoundError, QuorumNotMetError


class DKVSClient:
    """Client SDK for DKVS Distributed Key-Value Store."""

    def __init__(self, coordinator_url: str = "http://127.0.0.1:7000", api_key: str | None = None) -> None:
        self.base_url = coordinator_url.rstrip("/")
        self.api_key = api_key

    def _request(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
        timeout: float = 3.0,
    ) -> tuple[int, dict[str, Any]]:
        url = f"{self.base_url}{path}"
        headers: dict[str, str] = {}
        if self.api_key:
            headers["X-Api-Key"] = self.api_key
        data = None
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = request.Request(url=url, data=data, headers=headers, method=method)
        try:
            with request.urlopen(req, timeout=timeout) as response:
                body = json.loads(response.read().decode("utf-8"))
                return response.status, body
        except error.HTTPError as exc:
            raw = exc.read().decode("utf-8")
            body = json.loads(raw) if raw else {"error": exc.reason}
            return exc.code, body
        except (error.URLError, TimeoutError, OSError) as exc:
            raise DKVSError(f"connection error to {url}: {exc}") from exc

    def get(self, key: str, r: int | None = None, explain: bool = False) -> dict[str, Any]:
        """
        Retrieve key value from DKVS cluster.
        Raises `KeyNotFoundError` if tombstoned or missing, or `QuorumNotMetError` on quorum failure.
        """
        params = []
        if r is not None:
            params.append(f"R={r}")
        if explain:
            params.append("explain=1")
        query = ("?" + "&".join(params)) if params else ""
        status, body = self._request("GET", f"/get/{key}{query}")
        if status == HTTPStatus.OK:
            return body
        if status == HTTPStatus.NOT_FOUND:
            raise KeyNotFoundError(f"key not found: {key!r}")
        if status == HTTPStatus.SERVICE_UNAVAILABLE:
            raise QuorumNotMetError(
                operation="get",
                required=body.get("required_R", r or 1),
                acknowledged=body.get("replica_responses", 0),
                owners=body.get("owners", []),
            )
        raise DKVSError(f"unexpected get response ({status}): {body}")

    def put(self, key: str, value: str, w: int | None = None) -> dict[str, Any]:
        """
        Store key-value pair across `W` replicas.
        Raises `QuorumNotMetError` if fewer than `W` replicas acknowledge the write.
        """
        payload: dict[str, Any] = {"key": key, "value": value}
        if w is not None:
            payload["W"] = w
        status, body = self._request("POST", "/put", payload=payload)
        if status == HTTPStatus.OK:
            return body
        if status == HTTPStatus.BAD_GATEWAY:
            raise QuorumNotMetError(
                operation="put",
                required=body.get("required_W", w or 1),
                acknowledged=body.get("writes_ack", 0),
                owners=body.get("owners", []),
            )
        raise DKVSError(f"unexpected put response ({status}): {body}")

    def delete(self, key: str, w: int | None = None) -> dict[str, Any]:
        """
        Mark `key` with a deletion tombstone across `W` replicas.
        """
        query = f"?W={w}" if w is not None else ""
        status, body = self._request("DELETE", f"/delete/{key}{query}")
        if status == HTTPStatus.OK:
            return body
        if status == HTTPStatus.BAD_GATEWAY:
            raise QuorumNotMetError(
                operation="delete",
                required=body.get("required_W", w or 1),
                acknowledged=body.get("deletes_ack", 0),
                owners=body.get("owners", []),
            )
        raise DKVSError(f"unexpected delete response ({status}): {body}")

    def cluster_state(self) -> dict[str, Any]:
        """Fetch current coordinator routing and quorum configuration."""
        _, body = self._request("GET", "/cluster/state")
        return body

    def metrics(self) -> dict[str, Any]:
        """Fetch current metrics counters snapshot."""
        _, body = self._request("GET", "/metrics")
        return body

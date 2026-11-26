"""HTTP client for the local device protocol described in README.md."""

from __future__ import annotations

import http.client
import json
from dataclasses import dataclass
from typing import Any, Dict, Optional
from urllib.parse import quote, urlsplit


class DeviceTransportError(Exception):
    def __init__(self, message: str, *, status: Optional[int] = None,
                 reply: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.status = status
        self.reply = reply or {}


@dataclass
class HttpDeviceClient:
    base_url: str = "http://127.0.0.1:8090"
    timeout: float = 5.0

    def _request(self, method: str, node: str, part: str,
                 body: Optional[bytes] = None) -> tuple[int, Dict[str, Any]]:
        url = urlsplit(self.base_url)
        path = f"/devices/{quote(node, safe='')}/parts/{quote(part, safe='')}"
        path = url.path.rstrip("/") + path if url.path else path
        connection = http.client.HTTPConnection(url.hostname, url.port, timeout=self.timeout)
        try:
            headers = {"Accept": "application/json"}
            if body is not None:
                headers["Content-Type"] = "application/octet-stream"
            connection.request(method, path, body=body, headers=headers)
            response = connection.getresponse()
            data = response.read()
            try:
                reply = json.loads(data.decode("utf-8")) if data else {}
            except (UnicodeDecodeError, json.JSONDecodeError):
                reply = {"state": "invalid_reply", "raw_sha256?": True}
            return response.status, reply
        except (http.client.HTTPException, OSError) as exc:
            raise DeviceTransportError(str(exc)) from exc
        finally:
            connection.close()

    def put(self, node: str, part: str, data: bytes) -> Dict[str, Any]:
        try:
            status, reply = self._request("PUT", node, part, data)
        except DeviceTransportError as exc:
            raise DeviceTransportError(f"PUT {node}/{part} result unknown: {exc}") from exc
        reply["_status"] = status
        return reply

    def status(self, node: str, part: str) -> Dict[str, Any]:
        status, reply = self._request("GET", node, part, None)
        reply["_status"] = status
        return reply

    def delete(self, node: str, part: str) -> Dict[str, Any]:
        try:
            status, reply = self._request("DELETE", node, part, None)
        except DeviceTransportError as exc:
            raise DeviceTransportError(f"DELETE {node}/{part} result unknown: {exc}") from exc
        reply["_status"] = status
        return reply


class MemoryDeviceClient:
    """Test double with the same method surface as HttpDeviceClient."""

    def __init__(self):
        self.parts: Dict[tuple[str, str], bytes] = {}
        self.calls = []

    def put(self, node, part, data):
        self.calls.append(("PUT", node, part, len(data)))
        self.parts[(node, part)] = bytes(data)
        return {"state": "durable", "_status": 200}

    def status(self, node, part):
        self.calls.append(("GET", node, part))
        data = self.parts.get((node, part))
        if data is None:
            return {"state": "absent", "_status": 404}
        import hashlib
        return {"state": "durable", "sha256": hashlib.sha256(data).hexdigest(), "_status": 200}

    def delete(self, node, part):
        self.calls.append(("DELETE", node, part))
        self.parts.pop((node, part), None)
        return {"state": "deleted", "_status": 200}


class LocalDeviceClient:
    """Filesystem-backed local device tier using the same method surface."""

    def __init__(self, root: str | "Path"):
        from pathlib import Path
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def _path(self, node: str, part: str):
        from pathlib import Path
        # Device names are path segments in the HTTP protocol; keep traversal out.
        node = Path(node).name
        part = Path(part).name
        directory = self.root / node
        directory.mkdir(parents=True, exist_ok=True)
        return directory / part

    def put(self, node, part, data):
        import hashlib
        path = self._path(node, part)
        tmp = path.with_name(path.name + ".tmp")
        tmp.write_bytes(data)
        tmp.replace(path)
        return {"state": "durable", "sha256": hashlib.sha256(data).hexdigest(), "_status": 200}

    def status(self, node, part):
        path = self._path(node, part)
        if not path.exists():
            return {"state": "absent", "_status": 404}
        import hashlib
        data = path.read_bytes()
        return {"state": "durable", "sha256": hashlib.sha256(data).hexdigest(), "_status": 200}

    def delete(self, node, part):
        path = self._path(node, part)
        path.unlink(missing_ok=True)
        return {"state": "deleted", "_status": 200}

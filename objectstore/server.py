"""Threading HTTP service for uploads, range reads and reconciliation."""

from __future__ import annotations

import json
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, Optional
from urllib.parse import parse_qs, urlsplit

from .devices import LocalDeviceClient
from .errors import StorageError
from .harness import EventHarness
from .service import StorageService


def _query_one(query: Dict[str, list], name: str, default=None):
    values = query.get(name)
    return values[0] if values else default


class ObjectStoreServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address, service: StorageService):
        self.service = service
        self.event_harness = EventHarness(service=service)
        super().__init__(address, ObjectStoreHandler)


def build_server(host: str = "127.0.0.1", port: int = 8080, *,
                 data_dir: str | Path | None = None,
                 device_base_url: str | None = None,
                 service: StorageService | None = None) -> ObjectStoreServer:
    if service is None:
        if device_base_url:
            service = StorageService(data_dir, device_base_url=device_base_url)
        else:
            client = LocalDeviceClient(Path(data_dir or ".objectstore-data") / "devices")
            service = StorageService(data_dir, device_client=client)
    return ObjectStoreServer((host, int(port)), service)


class ObjectStoreHandler(BaseHTTPRequestHandler):
    server: ObjectStoreServer
    protocol_version = "HTTP/1.1"

    @property
    def service(self) -> StorageService:
        return self.server.service

    def log_message(self, fmt: str, *args: Any) -> None:
        # Tests and demos can attach a logging service; stay quiet by default.
        if getattr(self.server, "verbose", False):
            super().log_message(fmt, *args)

    # ---------- response helpers ----------

    def send_json(self, status: int, payload: Any,
                  extra_headers: Optional[Dict[str, str]] = None) -> None:
        data = json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        if extra_headers:
            for key, value in extra_headers.items():
                self.send_header(key, value)
        self.end_headers()
        self.wfile.write(data)

    def send_binary(self, status: int, data: bytes, *, content_type="application/octet-stream",
                    extra_headers: Optional[Dict[str, str]] = None) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Accept-Ranges", "bytes")
        if extra_headers:
            for key, value in extra_headers.items():
                self.send_header(key, value)
        self.end_headers()
        self.wfile.write(data)

    def read_json(self) -> Dict[str, Any]:
        body = self.read_body()
        if not body:
            return {}
        try:
            value = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise StorageError("request body must be JSON", code="invalid_json") from exc
        if not isinstance(value, dict):
            raise StorageError("JSON request body must be an object", code="invalid_json")
        return value

    def read_body(self) -> bytes:
        length = int(self.headers.get("Content-Length", "0") or 0)
        if length < 0 or length > 512 << 20:
            raise StorageError("invalid or excessive Content-Length", status=413,
                               code="invalid_length")
        return self.rfile.read(length) if length else b""

    def now(self, query: Dict[str, list], body: Optional[dict] = None):
        raw = _query_one(query, "at") or self.headers.get("X-Now")
        if raw is None and body:
            raw = body.get("at") or body.get("now")
        if raw is None:
            return None
        try:
            return float(raw)
        except (TypeError, ValueError) as exc:
            raise StorageError("at/now must be numeric", status=400,
                               code="invalid_timestamp") from exc

    def handle_error(self, exc: Exception) -> None:
        if isinstance(exc, StorageError):
            headers = None
            if exc.code == "range_not_satisfiable":
                size = (exc.details or {}).get("size")
                if size is not None:
                    headers = {"Content-Range": f"bytes */{size}"}
            self.send_json(exc.status, exc.to_dict(), headers)
        else:
            self.send_json(500, {"ok": False, "error": "internal_error",
                                 "message": str(exc)})

    # ---------- routing ----------

    def do_GET(self) -> None:
        self.route("GET")

    def do_POST(self) -> None:
        self.route("POST")

    def do_PUT(self) -> None:
        self.route("PUT")

    def do_DELETE(self) -> None:
        self.route("DELETE")

    def route(self, method: str) -> None:
        split = urlsplit(self.path)
        path = split.path.rstrip("/") or "/"
        query = parse_qs(split.query)
        try:
            self.dispatch(method, path, query)
        except StorageError as exc:
            self.handle_error(exc)
        except (BrokenPipeError, ConnectionResetError):
            return
        except Exception as exc:  # keep local service alive
            self.handle_error(exc)

    def dispatch(self, method: str, path: str, query: Dict[str, list]) -> None:
        at = self.now(query)

        if method == "GET" and path == "/healthz":
            self.send_json(200, {"ok": True, "service": "objectstore"})
            return
        if method == "GET" and path == "/":
            self.send_json(200, self.describe())
            return

        event_names = {"begin", "part", "commit", "cancel", "timeout", "expire",
                       "receipt", "restart",
                       "recover", "open_read", "range_read", "query_usage",
                       "tick", "reconcile", "events"}
        event_match = re.fullmatch(r"/(?:api/)?(" + "|".join(event_names) + r")", path)
        if event_match:
            name = event_match.group(1)
            if method == "GET" and name in {"query_usage", "reconcile", "recover"}:
                event = {"action": name, "tenant": _query_one(query, "tenant", "default"),
                         "at": at}
            elif method == "POST":
                event = self.read_json()
                event.setdefault("action", name)
            else:
                self.send_json(405, {"ok": False, "error": "method_not_allowed"})
                return
            wrapped = self.server.event_harness.handle(event)
            result = wrapped["result"]
            status = 200
            if isinstance(result, dict):
                if result.get("ok") is False or result.get("error"):
                    code = result.get("code") or result.get("error")
                    status = 409 if code in {"base_conflict", "conflict", "session_closed"} else 400
            self.send_json(status, wrapped)
            return

        # Device protocol endpoint for the embedded LocalDeviceClient/files.
        match = re.fullmatch(r"/devices/([A-Za-z0-9_.-]+)/parts/([A-Za-z0-9_.-]+)", path)
        if match:
            self.device_route(method, match.group(1), match.group(2))
            return

        if method in {"POST", "PUT"} and path in {"/v1/policy", "/api/policy"}:
            body = self.read_json()
            self.send_json(200, {"ok": True, "policy": self.service.configure_policy(body, at=at)})
            return

        if method in {"POST", "PUT"} and path in {"/v1/seed", "/api/seed"}:
            body = self.read_json()
            data = self.read_body() if body.get("_raw_body") else b""
            # JSON seed uses base64/hex to remain JSON-friendly.
            raw = body.get("data_base64")
            if raw is not None:
                import base64
                data = base64.b64decode(raw)
            elif body.get("data_hex") is not None:
                data = bytes.fromhex(body["data_hex"])
            result = self.service.seed_version(
                key=body["key"], version=int(body.get("version", 1)), data=data,
                tenant=body.get("tenant", "default"), at=body.get("at", at),
                name=body.get("name"))
            self.send_json(200, {"ok": True, "version": result})
            return

        if method == "POST" and path in {"/v1/begin", "/v1/sessions", "/api/sessions"}:
            body = self.read_json()
            self.send_json(200, self.service.begin(body, at=body.get("at", at)))
            return

        match = re.fullmatch(r"/v1/sessions/([^/]+)/parts(?:/(\d+))?", path)
        if match and method in {"POST", "PUT"}:
            session_id, index_text = match.groups()
            body = self.read_body()
            index = int(index_text if index_text is not None else
                        _query_one(query, "index", self.headers.get("X-Part-Index", "0")))
            offset = int(_query_one(query, "offset", self.headers.get("X-Offset", "0")))
            name = _query_one(query, "name") or self.headers.get("X-Part-Name")
            result = self.service.upload_part(session_id, index, offset, body,
                                              name=name, at=at)
            self.send_json(200, result)
            return

        match = re.fullmatch(r"/v1/sessions/([^/]+)/(commit|cancel)", path)
        if match and method == "POST":
            session_id, action = match.groups()
            body = self.read_json()
            call_at = body.get("at", at)
            if action == "commit":
                result = self.service.commit(session_id, at=call_at)
            else:
                result = self.service.cancel(session_id, at=call_at,
                                             reason=body.get("reason", "canceled"))
            status = 200 if result.get("ok", True) or result.get("state") == "canceled" else 409
            self.send_json(status, result)
            return

        match = re.fullmatch(r"/v1/sessions/([^/]+)", path)
        if match and method == "GET":
            self.send_json(200, self.service.store.session_report(match.group(1), at=at))
            return

        if method == "POST" and path in {"/v1/receipts", "/v1/device-receipts"}:
            body = self.read_json()
            self.send_json(200, self.service.receipt(body, at=body.get("at", at)))
            return

        if method == "GET" and path in {"/v1/reconcile", "/v1/recovery"}:
            self.send_json(200, self.service.reconcile(at=at))
            return
        if method == "POST" and path in {"/v1/recover", "/v1/restart"}:
            body = self.read_json()
            result = self.service.restart(at=body.get("at", at),
                                          query_devices=bool(body.get("query_devices", True)))
            self.send_json(200, result)
            return

        if method == "GET" and path in {"/v1/usage", "/v1/accounting"}:
            tenant = _query_one(query, "tenant", "default")
            self.send_json(200, self.service.usage(tenant, at=at))
            return
        match = re.fullmatch(r"/v1/tenants/([^/]+)/usage", path)
        if match and method == "GET":
            self.send_json(200, self.service.usage(match.group(1), at=at))
            return

        if method == "POST" and path in {"/v1/read", "/v1/reads", "/v1/open_read"}:
            body = self.read_json()
            self.send_json(200, self.service.open_read(body, at=body.get("at", at)))
            return

        match = re.fullmatch(r"/v1/read/([^/]+)(?:/range)?", path)
        if match and method == "GET":
            token = match.group(1)
            offset, length = self.range_parameters(query, token)
            result = self.service.range_read(token, offset, length, at=at)
            data = result.pop("data")
            headers = {"Content-Range": result["content_range"],
                       "X-Object-Version": str(result["version"])}
            status = 206 if length is not None or _query_one(query, "offset") or self.headers.get("Range") else 200
            if status == 200:
                headers.pop("Content-Range", None)
            self.send_binary(status, data, extra_headers=headers)
            return

        match = re.fullmatch(r"/v1/tokens/([^/]+)", path)
        if match and method == "GET":
            lease = self.service.store.state["tokens"].get(match.group(1))
            if not lease:
                from .errors import NotFoundError
                raise NotFoundError("unknown token", code="unknown_token")
            self.send_json(200, lease)
            return

        match = re.fullmatch(r"/v1/keys/([^/]+)/versions/(\d+)", path)
        if match and method == "GET":
            tenant = _query_one(query, "tenant") or self.headers.get("X-Tenant")
            self.send_json(200, self.service.store.get_version(
                match.group(1), int(match.group(2)), tenant))
            return
        match = re.fullmatch(r"/v1/keys/([^/]+)", path)
        if match and method == "GET":
            tenant = _query_one(query, "tenant") or self.headers.get("X-Tenant")
            key = match.group(1)
            key_id = self.service.store.key_id(tenant, key) if tenant else None
            key_state = self.service.store.state["keys"].get(key_id) if key_id else None
            if key_state is None and tenant is None:
                matches = [ks for kid, ks in self.service.store.state["keys"].items()
                           if kid.split("\u0000", 1)[-1] == key]
                key_state = matches[0] if len(matches) == 1 else None
            if not key_state:
                from .errors import NotFoundError
                raise NotFoundError("unknown key", code="unknown_key")
            current = key_state.get("current")
            payload = {"key": key, "tenant": key_state.get("tenant"),
                       "current_version": current,
                       "version": self.service.store.get_version(
                           key, current, key_state.get("tenant"))}
            self.send_json(200, payload)
            return

        if method == "GET" and path in {"/v1/objects", "/v1/objects/download"}:
            key = _query_one(query, "key")
            token = _query_one(query, "token")
            if token:
                offset, length = self.range_parameters(query, token)
                result = self.service.range_read(token, offset, length, at=at)
                data = result.pop("data")
                self.send_binary(206 if offset or length is not None else 200, data,
                                 extra_headers={"Content-Range": result["content_range"]})
                return
            version = _query_one(query, "version")
            tenant = _query_one(query, "tenant") or self.headers.get("X-Tenant")
            record = self.service.store.get_version(
                key, int(version) if version else None, tenant)
            opened = self.service.open_read({"key": key, "version": record["version"],
                                             "tenant": record.get("tenant", "default")}, at=at)
            result = self.service.range_read(opened["token"], 0, None, at=at)
            data = result.pop("data")
            self.send_binary(200, data, extra_headers={"X-Read-Token": opened["token"]})
            return

        self.send_json(404, {"ok": False, "error": "route_not_found",
                             "method": method, "path": path})

    def range_parameters(self, query, token: Optional[str] = None):
        try:
            offset = int(_query_one(query, "offset", "0"))
            length_raw = _query_one(query, "length")
            length = None if length_raw in (None, "-1") else int(length_raw)
        except (TypeError, ValueError) as exc:
            raise StorageError("offset and length must be integers", status=400,
                               code="invalid_range") from exc
        if offset < 0 or (length is not None and length < 0):
            raise StorageError("range values must be non-negative", status=400,
                               code="invalid_range")
        range_header = self.headers.get("Range")
        if range_header and range_header.startswith("bytes="):
            spec = range_header[6:].split(",", 1)[0].strip()
            try:
                start_text, end_text = spec.split("-", 1)
                if start_text:
                    header_offset = int(start_text)
                    header_end = int(end_text) if end_text else None
                    if _query_one(query, "offset") is None:
                        offset = header_offset
                    if header_end is not None and length_raw is None:
                        length = max(0, header_end - offset + 1)
                elif end_text:
                    suffix_length = int(end_text)
                    if suffix_length < 0:
                        raise ValueError
                    total_size = self.token_object_size(token)
                    offset = max(0, total_size - suffix_length)
                    length = min(suffix_length, total_size)
            except StorageError:
                raise
            except (ValueError, IndexError) as exc:
                raise StorageError("malformed Range header", status=400,
                                   code="invalid_range") from exc
        return offset, length

    def token_object_size(self, token: Optional[str]) -> int:
        if not token:
            raise StorageError("suffix range requires a read token", status=416,
                               code="range_not_satisfiable")
        lease = self.service.store.state["tokens"].get(token)
        if not lease:
            from .errors import NotFoundError
            raise NotFoundError("unknown read token", code="unknown_token")
        version = self.service.store.get_version(
            lease["key"], lease["version"], lease.get("tenant"))
        return int(version["size"])

    def device_route(self, method: str, node: str, part: str) -> None:
        client = self.service.devices
        # The default standalone client is LocalDeviceClient.  In fixture mode
        # object service calls out; this route is still useful for loopback/local.
        if not isinstance(client, LocalDeviceClient):
            self.send_json(409, {"state": "external_device_tier",
                                 "message": "this process is configured with an external device client"})
            return
        if method == "PUT":
            data = self.read_body()
            reply = client.put(node, part, data)
            status = int(reply.pop("_status", 200))
            self.send_json(status, reply)
        elif method == "GET":
            reply = client.status(node, part)
            status = int(reply.pop("_status", 200))
            self.send_json(status, reply)
        elif method == "DELETE":
            reply = client.delete(node, part)
            status = int(reply.pop("_status", 200))
            self.send_json(status, reply)
        else:
            self.send_json(405, {"state": "method_not_allowed"})

    def describe(self) -> Dict[str, Any]:
        port = self.server.server_address[1]
        return {
            "service": "objectstore",
            "ok": True,
            "endpoints": [
                "POST /v1/sessions",
                "PUT /v1/sessions/{session}/parts/{index}?offset=0&name=part",
                "POST /v1/sessions/{session}/commit",
                "POST /v1/sessions/{session}/cancel",
                "GET /v1/sessions/{session}",
                "POST /v1/receipts",
                "GET /v1/reconcile",
                "POST /v1/restart",
                "GET /v1/usage?tenant=...",
                "POST /v1/read",
                "GET /v1/read/{token}?offset=0&length=n",
                "GET /v1/keys/{key}",
            ],
            "port": port,
        }


def serve(host: str = "127.0.0.1", port: int = 8080, **kwargs) -> None:
    server = build_server(host, port, **kwargs)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()

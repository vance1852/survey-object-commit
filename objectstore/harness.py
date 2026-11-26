"""Event-shaped facade.

This is useful when a test or driver already has the action vocabulary used by
fixtures (``begin``, ``part``, ``commit``, ``receipt`` ...).  HTTP callers
should normally use the REST API in :mod:`objectstore.server`.
"""

from __future__ import annotations

import base64
from pathlib import Path
from typing import Any, Dict, Optional

from .devices import MemoryDeviceClient
from .errors import StorageError
from .service import StorageService


class EventHarness:
    def __init__(self, *, data_dir=None, device_base_url: Optional[str] = None,
                 device_client=None, fixture_dir: str | Path | None = None,
                 tenant: str = "default", service: Optional[StorageService] = None):
        if service is not None:
            self.service = service
        else:
            if device_client is None and device_base_url is None:
                device_client = MemoryDeviceClient()
            self.service = StorageService(data_dir, device_client=device_client,
                                          device_base_url=device_base_url)
        self.fixture_dir = Path(fixture_dir) if fixture_dir else None
        self.tenant = tenant
        self.outputs = []

    def handle(self, event: Dict[str, Any], blob: Optional[bytes] = None) -> Dict[str, Any]:
        action = event.get("action") or event.get("type")
        at = event.get("at") or event.get("now")
        try:
            if action == "configure_policy":
                result = self.service.configure_policy(event.get("policy", event), at=at)
            elif action == "begin":
                spec = dict(event)
                spec.setdefault("tenant", self.tenant)
                result = self.service.begin(spec, at=at)
            elif action == "part":
                data = blob if blob is not None else self._part_bytes(event)
                name = event.get("name") or event.get("part_name")
                if not name and event.get("file"):
                    name = Path(event["file"]).name.split(".")[0]
                result = self.service.upload_part(
                    event["session"], int(event.get("index", 0)),
                    int(event.get("offset", 0)), data, name=name, at=at)
            elif action == "commit":
                result = self.service.commit(event["session"], at=at)
            elif action == "cancel":
                result = self.service.cancel(event["session"], at=at,
                                             reason=event.get("reason", "canceled"))
            elif action in {"timeout", "expire"}:
                result = self.service.timeout_session(event["session"], at=at)
            elif action in {"restart", "recover"}:
                result = self.service.restart(at=at, query_devices=bool(event.get("query_devices", True)))
            elif action == "receipt":
                receipt = {k: v for k, v in event.items() if k not in {"at", "action", "type"}}
                receipt.setdefault("tenant", self.tenant)
                result = self.service.receipt(receipt, at=at)
            elif action == "open_read":
                spec = dict(event)
                spec.setdefault("tenant", self.tenant)
                result = self.service.open_read(spec, at=at)
            elif action == "range_read":
                read = self.service.range_read(
                    event["token"], int(event.get("offset", 0)),
                    None if event.get("length") is None else int(event["length"]), at=at)
                data = read.pop("data")
                read["data_base64"] = base64.b64encode(data).decode("ascii")
                read["data_hex"] = data.hex()
                result = read
            elif action == "query_usage":
                result = self.service.usage(event.get("tenant") or self.tenant, at=at)
            elif action == "tick":
                result = self.service.store.tick(at=event.get("now", at))
            elif action == "reconcile":
                result = self.service.reconcile(at=at)
            else:
                result = {"ok": False, "code": "unknown_action", "action": action}
        except StorageError as exc:
            result = exc.to_dict()
        wrapped = {"action": action, "at": at, "result": result}
        self.outputs.append(wrapped)
        return wrapped

    def _part_bytes(self, event: Dict[str, Any]) -> bytes:
        if event.get("data_base64") is not None:
            return base64.b64decode(event["data_base64"])
        if event.get("data_hex") is not None:
            return bytes.fromhex(event["data_hex"])
        if event.get("data") is not None and isinstance(event["data"], (bytes, bytearray)):
            return bytes(event["data"])
        if event.get("file") and self.fixture_dir:
            return (self.fixture_dir / "objects" / event["file"]).read_bytes()
        raise ValueError("part event requires blob, data_base64/data_hex, or fixture_dir/file")


Harness = EventHarness
StorageHarness = EventHarness

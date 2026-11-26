"""Deterministic replay of a fixture's event timeline against StorageService."""

from __future__ import annotations

import json
import tempfile
import threading
from pathlib import Path
from typing import Any, Dict, List, Optional

from .errors import StorageError
from .service import StorageService


def part_name_from_file(file_name: str) -> str:
    return Path(str(file_name)).name.split(".")[0]


class FixtureReplayer:
    def __init__(self, fixture_dir: str | Path, device_base_url: str, *,
                 data_dir: str | Path | None = None, tenant: Optional[str] = None):
        self.fixture_dir = Path(fixture_dir)
        self.record = json.loads((self.fixture_dir / "events.json").read_text("utf-8"))
        if data_dir is None:
            self._temp = tempfile.TemporaryDirectory(prefix="objectstore-replay-")
            data_dir = Path(self._temp.name)
        else:
            self._temp = None
        self.data_dir = Path(data_dir)
        query_tenants = [e.get("tenant") for e in self.record.get("events", [])
                         if e.get("action") == "query_usage" and e.get("tenant")]
        self.tenant = tenant or (query_tenants[0] if query_tenants else "default")
        self.service = StorageService(self.data_dir, device_base_url=device_base_url)
        self.outputs: List[Dict[str, Any]] = []
        self._seed_open_reads()

    def close(self):
        if self._temp is not None:
            self._temp.cleanup()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()

    def object_bytes(self, file_name: str) -> bytes:
        return (self.fixture_dir / "objects" / file_name).read_bytes()

    def _seed_open_reads(self):
        """Represent the pre-existing version named by an open_read event."""
        policy = self.record.get("policy", {})
        self.service.configure_policy(policy, at=0)
        for event in self.record.get("events", []):
            if event.get("action") != "open_read" or not event.get("file"):
                continue
            key = event["key"]
            version = int(event["version"])
            existing = self.service.store.state.get("keys", {}).get(key, {}).get("versions", {}).get(str(version))
            if not existing:
                data = self.object_bytes(event["file"])
                self.service.seed_version(key=key, version=version, data=data,
                                          tenant=self.tenant, at=event.get("at", 0),
                                          name=part_name_from_file(event["file"]))

    def run(self) -> Dict[str, Any]:
        last = None
        for position, event in enumerate(self.record.get("events", [])):
            last = self.dispatch(event, position)
        return {
            "tenant": self.tenant,
            "outputs": self.outputs,
            "last": last,
            "usage": self.service.usage(self.tenant, at=self._last_at),
            "recovery": self.service.reconcile(at=self._last_at),
        }

    @property
    def _last_at(self):
        events = self.record.get("events", [])
        return events[-1].get("at") if events else None

    def dispatch(self, event: Dict[str, Any], position: Optional[int] = None) -> Dict[str, Any]:
        action = event["action"]
        at = event.get("at")
        result: Any
        try:
            if action == "begin":
                spec = dict(event)
                spec.setdefault("tenant", self.tenant)
                result = self.service.begin(spec, at=at)
            elif action == "part":
                data = self.object_bytes(event["file"])
                name = event.get("name") or part_name_from_file(event["file"])
                result = self.service.upload_part(
                    event["session"], int(event["index"]), int(event.get("offset", 0)),
                    data, name=name, at=at)
            elif action == "commit":
                result = self.service.commit(event["session"], at=at)
            elif action == "cancel":
                result = self.service.cancel(event["session"], at=at,
                                             reason=event.get("reason", "canceled"))
            elif action in {"timeout", "expire"}:
                result = self.service.timeout_session(event["session"], at=at)
            elif action == "restart":
                result = self.service.restart(at=at, query_devices=True)
            elif action == "receipt":
                receipt = {k: v for k, v in event.items() if k not in {"at", "action"}}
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
                expected = self._expected_range(event)
                read["expected_sha256?"] = True
                read["matches_fixture"] = expected == read["data"]
                read["data_hex"] = read["data"].hex()
                read.pop("data", None)
                result = read
            elif action == "query_usage":
                result = self.service.usage(event.get("tenant") or self.tenant, at=at)
            elif action == "tick":
                result = self.service.store.tick(at=event.get("now", at))
            else:
                result = {"ok": False, "code": "unknown_action", "action": action}
        except StorageError as exc:
            result = exc.to_dict()
        wrapped = {"position": position, "at": at, "action": action, "result": self._jsonable(result)}
        self.outputs.append(wrapped)
        return wrapped

    def _expected_range(self, event: Dict[str, Any]) -> bytes:
        token = event["token"]
        lease = self.service.store.state["tokens"][token]
        file_name = lease.get("file")
        if not file_name:
            raise KeyError("fixture token has no file reference")
        data = self.object_bytes(file_name)
        offset = int(event.get("offset", 0))
        length = event.get("length")
        return data[offset:] if length is None else data[offset:offset + int(length)]

    @staticmethod
    def _jsonable(value: Any) -> Any:
        if isinstance(value, (str, int, float, bool)) or value is None:
            return value
        if isinstance(value, bytes):
            return {"bytes_hex": value.hex()}
        if isinstance(value, dict):
            return {str(k): FixtureReplayer._jsonable(v) for k, v in value.items()
                    if k != "data"}
        if isinstance(value, (list, tuple)):
            return [FixtureReplayer._jsonable(v) for v in value]
        return str(value)


def replay(fixture_dir: str | Path, device_base_url: str, **kwargs) -> Dict[str, Any]:
    with FixtureReplayer(fixture_dir, device_base_url, **kwargs) as player:
        return player.run()


def run_fixture_scenario(fixture_dir: str | Path, *, data_dir: str | Path | None = None,
                         tenant: Optional[str] = None) -> Dict[str, Any]:
    """Start the repository's fixture device server and replay one record."""
    import sys
    from pathlib import Path as _Path

    root = _Path(__file__).resolve().parent.parent
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))
    from device_fixture import FixtureServer

    fixture_dir = _Path(fixture_dir)
    server = FixtureServer(("127.0.0.1", 0), fixture_dir)
    thread = threading.Thread(target=server.serve_forever,
                              kwargs={"poll_interval": 0.01}, daemon=True)
    thread.start()
    try:
        with FixtureReplayer(
                fixture_dir, f"http://127.0.0.1:{server.server_port}",
                data_dir=data_dir, tenant=tenant) as player:
            result = player.run()
            result["unmatched_device_packets"] = len(server.pending)
            result["device_journal"] = list(server.journal)
            return result
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)

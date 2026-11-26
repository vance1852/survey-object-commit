"""High-level orchestration between metadata state and device protocol."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, Optional

from .core import ObjectStore, sha256_hex
from .devices import HttpDeviceClient
from .errors import StorageError


class StorageService:
    def __init__(self, data_dir: str | Path | None = None, *,
                 device_client: Any | None = None,
                 device_base_url: str | None = None):
        self.store = ObjectStore(data_dir)
        if device_client is not None:
            self.devices = device_client
        else:
            self.devices = HttpDeviceClient(device_base_url or "http://127.0.0.1:8090")
        if not self.store.state.get("policy", {}).get("devices"):
            # A zero-config local service gets two writable loopback devices.
            # Fixture policies replace/extend these limits via configure_policy().
            self.store.configure_policy({
                "durable_copies": 2,
                "devices": {"a": 1 << 50, "b": 1 << 50},
            })

    # Passthrough properties used by HTTP/CLI callers.
    @property
    def state(self):
        return self.store.state

    @property
    def lock(self):
        return self.store.lock

    def configure_policy(self, policy: Dict[str, Any], *, at=None):
        return self.store.configure_policy(policy, at=at)

    def seed_version(self, *, key: str, version: int, data: bytes,
                     tenant: str = "default", at=None, session: str = "seed",
                     name: Optional[str] = None):
        digest = sha256_hex(data)
        with self.store.lock:
            self.store.cas_write(digest, data)
            key_state = self.store._key_state(tenant, key)
            record = {
                "key": key, "version": int(version), "base": int(version) - 1,
                "tenant": tenant, "session": session, "size": len(data),
                "sha256": digest, "created_at": at, "state": "published",
                "seeded": True,
                "parts": [{"index": 0, "offset": 0, "size": len(data),
                           "sha256": digest, "name": name or digest}],
            }
            key_state["versions"][str(version)] = record
            if int(version) > int(key_state.get("current") or 0):
                key_state["current"] = int(version)
            self.store.save()
            return dict(record)

    def begin(self, spec: Dict[str, Any], *, at=None):
        return self.store.begin(spec, at=at)

    def upload_part(self, session_id: str, index: int, offset: int, data: bytes, *,
                    name: Optional[str] = None, at=None, replicate: bool = True):
        report = self.store.receive_part(session_id, index, offset, data, name=name, at=at)
        if replicate:
            self.replicate_part(session_id, index, at=at)
        return self.store.session_report(session_id, at=at)

    def replicate_part(self, session_id: str, index: int, *, at=None):
        plans = []
        durable = []
        name = digest = None
        with self.store.lock:
            session = self.store._get_session(session_id)
            part = session["parts"].get(str(index))
            if not part:
                raise StorageError("part has not been received", code="part_absent")
            digest = part["sha256"]
            size = int(part["size"])
            logical_name = part.get("logical_name") or part["name"]
            tenant = session.get("tenant") or "default"
            name = self.store.physical_name_for(logical_name, digest, tenant)
            part["logical_name"] = logical_name
            part["name"] = name
            required = int(self.store.state.get("policy", {}).get("durable_copies", 2))
            existing = self.store.replicas_for(name, digest, tenant)
            durable = [n for n, r in existing.items() if r.get("state") == "durable"]
            if len(durable) >= required:
                self.store.save()
                return [{"node": n, "skipped": True, "reason": "already_durable"} for n in durable]
            targets = self._target_nodes(name, digest, size, required, existing)
            # Reserve all chosen device slots atomically before network I/O.
            for node in targets:
                started = self.store.begin_device_put(
                    node=node, part=name, digest=digest, size=size,
                    session=session_id, index=index, tenant=tenant,
                    logical_name=logical_name, at=at)
                plans.append((node, started))
            self.store.save()

        results = []
        for node, started in plans:
            if started.get("skip"):
                results.append({"node": node, "skipped": True, **started})
            else:
                results.append(self._execute_put(session_id, node, name, digest, started["op"]["id"], at=at))
        return results

    def _target_nodes(self, name, digest, size, required, existing):
        policy_nodes = self.store.state.get("policy", {}).get("devices", {})
        # Every known allocation, including an ambiguous write/delete, occupies a
        # replica slot.  Do not pile on a third copy until that operation is
        # reconciled; otherwise a dropped response would cause duplicate charges.
        replica_count = len(existing)
        needed = max(0, int(required) - replica_count)
        used_nodes = set(existing.keys())
        usage = self.store.usage("__placement__")
        candidates = []
        for node, limit in policy_nodes.items():
            if node in used_nodes:
                continue
            device_usage = usage["devices"].get(node, {})
            available = device_usage.get("available_bytes")
            if available is None:
                available = int(limit)
            if int(available) >= int(size):
                candidates.append((int(available), str(node)))
        candidates.sort(key=lambda item: (-item[0], item[1]))
        return [node for _, node in candidates[:needed]]

    def _put_replica(self, session_id, index, node, name, digest, size, at=None):
        started = self.store.begin_device_put(
            node=node, part=name, digest=digest, size=size,
            session=session_id, index=index, at=at)
        if started.get("skip"):
            return {"node": node, "skipped": True, **started}
        return self._execute_put(session_id, node, name, digest, started["op"]["id"], at=at)

    def _execute_put(self, session_id, node, name, digest, op_id, at=None):
        try:
            reply = self.devices.put(node, name, self.store.cas_read(digest))
        except Exception as exc:  # device protocol uncertainty must persist
            self.store.record_put_transport_unknown(op_id, str(exc), at=at)
            try:
                status_reply = self.devices.status(node, name)
                result = self.store.complete_device_put(
                    op_id, int(status_reply.pop("_status", 200)), status_reply, at=at)
                return {"node": node, "op": op_id, "allocation": result,
                        "status_query": status_reply}
            except Exception as query_exc:
                return {"node": node, "op": op_id, "state": "unknown",
                        "error": str(exc), "query_error": str(query_exc)}
        status_code = int(reply.pop("_status", 200))
        allocation = self.store.complete_device_put(op_id, status_code, reply, at=at)
        return {"node": node, "op": op_id, "allocation": allocation, "reply": reply}

    def commit(self, session_id: str, *, at=None):
        return self.store.commit(session_id, at=at)

    def timeout_session(self, session_id: str, *, at=None):
        self.store.mark_timeout(session_id, at=at)
        return self.cancel(session_id, at=at, reason="timeout")

    def cancel(self, session_id: str, *, at=None, reason="canceled"):
        initial = self.store.cancel(session_id, at=at, reason=reason)
        deletions = initial.get("deletions", [])
        executed = []
        unknown_digests = set()
        for deletion in deletions:
            digest = deletion["sha256"]
            # Once one DELETE for a content segment is in doubt, pause deleting
            # its other replicas until recovery/receipt establishes their fate.
            if digest in unknown_digests:
                executed.append({**deletion, "skipped": True, "reason": "sibling_delete_unknown"})
                continue
            result = self._delete_replica(deletion, at=at)
            executed.append(result)
            if result.get("state") == "unknown":
                unknown_digests.add(digest)
            else:
                self.store.delete_cas_if_unreferenced(digest, at=at)
        report = self.store.session_report(session_id, at=at)
        report["executed_deletions"] = executed
        return report

    def _delete_replica(self, deletion: Dict[str, Any], at=None):
        started = self.store.begin_delete_if_unreferenced(deletion, at=at)
        if started.get("skip"):
            return {"node": deletion["node"], "part": deletion["part"],
                    "state": "skipped", **started}
        op = started["op"]
        node, part = deletion["node"], deletion["part"]
        try:
            reply = self.devices.delete(node, part)
            status = int(reply.pop("_status", 200))
            op_record = self.store.complete_device_delete(op["id"], status, reply, at=at)
            effective_state = (op_record or {}).get("state", "succeeded")
            return {"op": op["id"], "node": node, "part": part,
                    "state": "deleted" if effective_state == "succeeded" else "unknown",
                    "reply": reply}
        except Exception as exc:
            self.store.complete_device_delete(op["id"], 0, {}, at=at, dropped=True, error=str(exc))
            return {"op": op["id"], "node": node, "part": part, "state": "unknown", "error": str(exc)}

    def receipt(self, value: Dict[str, Any], *, at=None):
        result = self.store.apply_receipt(value, at=at)
        digest = value.get("sha256") or value.get("digest")
        if digest:
            self.store.delete_cas_if_unreferenced(digest, at=at)
        return result

    def recover(self, *, at=None, query_devices: bool = True):
        if query_devices:
            state = self.store.recovery_state(at=at)
            for op in state["pending_device_operations"]:
                try:
                    if op["method"] == "PUT":
                        reply = self.devices.status(op["node"], op["part"])
                        status = int(reply.pop("_status", 200))
                        self.store.complete_device_put(op["id"], status, reply, at=at)
                    elif op["method"] == "DELETE":
                        reply = self.devices.status(op["node"], op["part"])
                        status = int(reply.pop("_status", 200))
                        state = reply.get("state")
                        if status == 404 or state in {"deleted", "absent"}:
                            self.store.complete_device_delete(
                                op["id"], status, reply or {"state": "deleted"}, at=at)
                        elif state in {"durable", "staged"}:
                            # The object is still present, so deletion did not win.
                            self.store.complete_device_put(op["id"], status, reply, at=at)
                        else:
                            self.store.complete_device_delete(op["id"], status, reply, at=at)
                except Exception as exc:
                    # Remain pending; librarian can still reconcile it.
                    op["last_recovery_error"] = str(exc)
        return self.store.recovery_state(at=at)

    def restart(self, *, at=None, query_devices: bool = True):
        self.store.restart()
        return self.recover(at=at, query_devices=query_devices)

    def open_read(self, spec, *, at=None):
        return self.store.open_read(spec, at=at)

    def range_read(self, token, offset=0, length=None, *, at=None):
        return self.store.range_read(token, offset, length, at=at)

    def usage(self, tenant="default", *, at=None):
        return self.store.usage(tenant, at=at)

    def query_usage(self, tenant="default", *, at=None):
        return self.usage(tenant, at=at)

    def status(self, session_id: str, *, at=None):
        return self.store.session_report(session_id, at=at)

    def get_session(self, session_id: str, *, at=None):
        return self.store.session_report(session_id, at=at)

    def session_status(self, session_id: str, *, at=None):
        return self.store.session_report(session_id, at=at)

    def reconcile(self, *, at=None):
        return self.store.recovery_state(at=at)


# Common verb aliases used by different test drivers.
StorageService.begin_upload = StorageService.begin
StorageService.put_part = StorageService.upload_part
StorageService.part = StorageService.upload_part
StorageService.commit_upload = StorageService.commit
StorageService.cancel_upload = StorageService.cancel
StorageService.open_read_session = StorageService.open_read
StorageService.read_range = StorageService.range_read

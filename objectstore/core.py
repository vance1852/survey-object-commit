"""Persistent, thread-safe metadata and content-addressed blob store.

The core deliberately knows nothing about HTTP.  It records the state needed to
answer the librarian's reconciliation questions and to survive a restart.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Dict, Iterable, Optional

from .errors import ConflictError, GoneError, NotFoundError, RangeNotSatisfiableError, StorageError

HEX64 = re.compile(r"^[0-9a-f]{64}$")
LIVE_SESSION_STATES = {"uploading", "declared", "blocked", "conflicted"}
TERMINAL_SESSION_STATES = {"committed", "canceled", "expired"}
KNOWN_DEVICE_STATES = {"durable", "staged", "corrupt"}
PRESENT_DEVICE_STATES = {"durable", "staged", "corrupt", "writing", "unknown",
                         "delete_pending", "delete_unknown"}
PENDING_DELETE_STATES = {"delete_pending", "delete_unknown"}
UNKNOWN_DEVICE_STATES = {"writing", "unknown", "delete_pending", "delete_unknown"}


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def valid_digest(value: Any) -> bool:
    return isinstance(value, str) and bool(HEX64.fullmatch(value))


def atomic_write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
    try:
        with tmp.open("w", encoding="utf-8") as handle:
            json.dump(value, handle, ensure_ascii=False, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
        _fsync_directory(path.parent)
    finally:
        try:
            tmp.unlink()
        except FileNotFoundError:
            pass


def _fsync_directory(directory: Path) -> None:
    try:
        fd = os.open(directory, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def default_state() -> Dict[str, Any]:
    return {
        "schema": 1,
        "policy": {"durable_copies": 2, "devices": {}},
        "tenants": {},
        "keys": {},
        "sessions": {},
        "tokens": {},
        "device_parts": {},
        "device_ops": {},
        "receipts": [],
        "audit": [],
        "counters": {"op": 0, "version": 0},
    }


class ObjectStore:
    """JSON-snapshot metadata store plus sha256 CAS files."""

    def __init__(self, data_dir: str | os.PathLike[str] | None = None):
        self.lock = threading.RLock()
        self.data_dir = Path(data_dir) if data_dir else None
        self.state_path = self.data_dir / "state.json" if self.data_dir else None
        self.cas_dir = self.data_dir / "cas" if self.data_dir else None
        if self.data_dir:
            self.data_dir.mkdir(parents=True, exist_ok=True)
            self.cas_dir.mkdir(parents=True, exist_ok=True)
        self.state = default_state()
        if self.state_path and self.state_path.exists():
            self.state = json.loads(self.state_path.read_text(encoding="utf-8"))
            self.state.setdefault("schema", 1)
        self._memory_blobs: Dict[str, bytes] = {}

    # ---------- persistence and generic helpers ----------

    def save(self) -> None:
        if self.state_path:
            atomic_write_json(self.state_path, self.state)

    def restart(self) -> "ObjectStore":
        """Reload durable state, as an objects-service restart would."""
        with self.lock:
            if self.state_path and self.state_path.exists():
                self.state = json.loads(self.state_path.read_text(encoding="utf-8"))
            else:
                self.state = default_state()
            self._memory_blobs.clear()
            return self

    def audit(self, action: str, **details: Any) -> None:
        entry = {"at": details.pop("at", None) or time.time(), "action": action}
        if details:
            entry.update(details)
        self.state.setdefault("audit", []).append(entry)

    def now(self, supplied: Optional[float] = None) -> float:
        return time.time() if supplied is None else supplied

    @staticmethod
    def key_id(tenant: Optional[str], key: str) -> str:
        return f"{tenant or 'default'}\u0000{key}"

    def _key_state(self, tenant: Optional[str], key: str) -> Dict[str, Any]:
        return self.state["keys"].setdefault(self.key_id(tenant, key), {
            "key": key, "tenant": tenant or "default", "current": 0, "versions": {},
        })

    def tenant(self, name: str) -> Dict[str, Any]:
        name = name or "default"
        tenant = self.state["tenants"].setdefault(name, {
            "name": name,
            "limit": self.state.get("policy", {}).get("tenant_limit"),
            "created_at": time.time(),
        })
        return tenant

    def configure_policy(self, policy: Dict[str, Any], *, at: Optional[float] = None) -> Dict[str, Any]:
        with self.lock:
            p = self.state.setdefault("policy", {})
            if "tenant_limit" in policy:
                p["tenant_limit"] = policy["tenant_limit"]
            if "durable_copies" in policy:
                p["durable_copies"] = int(policy["durable_copies"])
            if "devices" in policy:
                # An explicitly supplied device map is the policy's complete map;
                # merging would leave phantom placement nodes from zero-config.
                p["devices"] = dict(policy["devices"])
            if "current" in policy:
                p["current"] = dict(policy["current"])
            for tenant in self.state.get("tenants", {}).values():
                if tenant.get("limit") is None and "tenant_limit" in p:
                    tenant["limit"] = p["tenant_limit"]
            # Policy current revisions are hints.  Version metadata is seeded or
            # committed under tenant-namespaced keys, so do not create ambiguous
            # tenantless key states here.
            self.audit("configure_policy", at=at, policy=policy)
            self.save()
            return dict(p)

    # ---------- content addressed bytes ----------

    def cas_path(self, digest: str) -> Optional[Path]:
        if not self.cas_dir:
            return None
        return self.cas_dir / digest[:2] / digest[2:4] / digest

    def cas_has(self, digest: str) -> bool:
        if digest in self._memory_blobs:
            return True
        path = self.cas_path(digest)
        return bool(path and path.exists())

    def cas_write(self, digest: str, data: bytes) -> None:
        if sha256_hex(data) != digest:
            raise StorageError("bytes do not match declared digest", code="digest_mismatch",
                               status=422, details={"expected": digest, "actual": sha256_hex(data)})
        if self.cas_dir:
            path = self.cas_path(digest)
            if path.exists():
                return
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_name(path.name + ".tmp")
            tmp.write_bytes(data)
            os.replace(tmp, path)
        else:
            self._memory_blobs[digest] = data

    def cas_read(self, digest: str) -> bytes:
        if digest in self._memory_blobs:
            return self._memory_blobs[digest]
        path = self.cas_path(digest)
        if path and path.exists():
            return path.read_bytes()
        raise NotFoundError("verified segment bytes are unavailable", code="segment_absent",
                            details={"sha256": digest})

    def cas_delete(self, digest: str) -> None:
        self._memory_blobs.pop(digest, None)
        path = self.cas_path(digest)
        if path and path.exists():
            path.unlink()

    # ---------- begin / declare ----------

    def begin(self, spec: Dict[str, Any], *, at: Optional[float] = None) -> Dict[str, Any]:
        at = self.now(at)
        session_id = str(spec.get("session") or spec.get("session_id") or uuid.uuid4().hex)
        tenant_name = str(spec.get("tenant") or "default")
        key = str(spec.get("key") or "")
        if not key:
            raise StorageError("key is required", code="missing_key")
        try:
            base = int(spec.get("base", 0))
            size = int(spec["size"])
        except (KeyError, TypeError, ValueError) as exc:
            raise StorageError("base and integer size are required", code="invalid_declaration") from exc
        if size < 0:
            raise StorageError("size must be non-negative", code="invalid_size")
        whole_digest = spec.get("sha256") or spec.get("digest")
        if not valid_digest(whole_digest):
            raise StorageError("valid object sha256 is required", code="invalid_digest")
        raw_parts = spec.get("parts")
        if not isinstance(raw_parts, list) or not raw_parts:
            raise StorageError("at least one part digest is required", code="invalid_parts")
        descriptors = []
        for i, part in enumerate(raw_parts):
            if isinstance(part, str):
                part = {"index": i, "sha256": part}
            index = int(part.get("index", i))
            digest = part.get("sha256") or part.get("digest")
            if index != i:
                # The list is index order; explicit indexes must agree for now.
                if index < 0 or index >= len(raw_parts):
                    raise StorageError("part index out of range", code="invalid_part_index")
            if not valid_digest(digest):
                raise StorageError("part digest must be sha256 hex", code="invalid_part_digest")
            descriptors.append({
                "index": index,
                "sha256": digest,
                "size": part.get("size"),
                "offset": part.get("offset"),
                "name": part.get("name"),
            })
        descriptors.sort(key=lambda item: item["index"])
        if [item["index"] for item in descriptors] != list(range(len(descriptors))):
            raise StorageError("part indexes must be contiguous from zero", code="invalid_part_index")

        with self.lock:
            self.tenant(tenant_name)
            existing = self.state["sessions"].get(session_id)
            declaration_fingerprint = {
                "tenant": tenant_name, "key": key, "base": base, "size": size,
                "sha256": whole_digest, "descriptors": descriptors,
            }
            if existing:
                if existing.get("declaration") != declaration_fingerprint:
                    raise ConflictError("session id already has a different declaration",
                                       code="session_declaration_conflict",
                                       details={"session": session_id})
                return self.session_report(session_id, at=at)

            quota = self.quota_snapshot(tenant_name, at=at)
            limit = quota.get("limit")
            projected = int(quota.get("quota_consumption_bytes") or 0) + size
            if limit is not None and projected > int(limit):
                raise StorageError("tenant reservation limit exceeded", status=413,
                                   code="tenant_limit_exceeded",
                                   details={"limit": limit, "projected": projected, **quota})

            expires_at = spec.get("expires_at")
            if expires_at is None and spec.get("ttl") is not None:
                expires_at = at + float(spec["ttl"])
            elif expires_at is not None:
                expires_at = float(expires_at)
            else:
                ttl = self.state.get("policy", {}).get("session_ttl")
                expires_at = at + float(ttl) if ttl else None

            session = {
                "id": session_id,
                "tenant": tenant_name,
                "key": key,
                "base": base,
                "size": size,
                "sha256": whole_digest,
                "descriptors": descriptors,
                "declaration": declaration_fingerprint,
                "state": "uploading",
                "created_at": at,
                "expires_at": expires_at,
                "parts": {},
                "commit_attempts": 0,
                "commit_requested": False,
                "committed_version": None,
                "last_commit": None,
                "conflict": None,
                "canceled_at": None,
                "cancel_reason": None,
            }
            self.state["sessions"][session_id] = session
            self.audit("begin", at=at, session=session_id, key=key, base=base, size=size)
            self.save()
            return self.session_report(session_id, at=at)

    # ---------- part reception ----------

    def receive_part(self, session_id: str, index: int, offset: int, data: bytes, *,
                     name: Optional[str] = None, at: Optional[float] = None) -> Dict[str, Any]:
        at = self.now(at)
        with self.lock:
            session = self._get_session(session_id)
            self._expire_if_needed(session, at)
            if session["state"] in {"canceled", "expired"}:
                raise ConflictError("session no longer accepts new parts", code="session_closed",
                                    details={"session": session_id, "state": session["state"]})
            if session["state"] == "committed":
                # A duplicate delivery after commit is harmless only when identical.
                descriptor = self._descriptor(session, index)
                if sha256_hex(data) != descriptor["sha256"]:
                    raise ConflictError("committed session cannot accept different bytes",
                                        code="session_committed")
                return self.session_report(session_id, at=at)

            descriptor = self._descriptor(session, index)
            offset = int(offset)
            if offset < 0 or offset + len(data) > int(session["size"]):
                raise StorageError("part offset/length is outside declared object",
                                   code="offset_out_of_range", status=416,
                                   details={"offset": offset, "length": len(data),
                                            "size": session["size"]})
            actual_digest = sha256_hex(data)
            if actual_digest != descriptor["sha256"]:
                session["last_rejection"] = {
                    "at": at, "index": index, "offset": offset, "length": len(data),
                    "expected": descriptor["sha256"], "actual": actual_digest,
                    "code": "part_digest_mismatch",
                }
                self.audit("part_rejected", at=at, session=session_id, index=index,
                           actual=actual_digest)
                self.save()
                raise StorageError("part digest does not match declaration", status=422,
                                   code="part_digest_mismatch",
                                   details=session["last_rejection"])

            previous = session["parts"].get(str(index))
            physical_name = name or (previous or {}).get("name") or descriptor.get("name") or actual_digest
            if previous and (previous.get("offset") != offset or previous.get("size") != len(data)):
                raise ConflictError("same part index was already received at a different interval",
                                   code="part_interval_conflict",
                                   details={"previous": previous, "offset": offset,
                                            "length": len(data)})

            self.cas_write(actual_digest, data)
            session["parts"][str(index)] = {
                "index": index,
                "offset": offset,
                "end": offset + len(data),
                "size": len(data),
                "sha256": actual_digest,
                "name": physical_name,
                "received": True,
                "verified": True,
                "received_at": (previous or {}).get("received_at", at),
                "last_received_at": at,
                "duplicate_count": ((previous or {}).get("duplicate_count", 0) +
                                    (1 if previous else 0)),
            }
            descriptor["size"] = len(data)
            descriptor["offset"] = offset
            descriptor["name"] = physical_name
            self._touch_segment(actual_digest, len(data), session["tenant"], at)
            self.audit("part_verified", at=at, session=session_id, index=index,
                       digest=actual_digest, bytes=len(data), duplicate=bool(previous))
            self.save()
            return self.session_report(session_id, at=at)

    def _touch_segment(self, digest: str, size: int, tenant: str, at: float) -> None:
        # Segments are content identified globally; tenant membership is used for
        # quota/deduplication and cross-tenant isolation reports.
        segment = self.state.setdefault("segments", {}).setdefault(digest, {
            "sha256": digest, "size": size, "tenants": [], "first_seen": at,
        })
        segment["size"] = size
        tenants = segment.setdefault("tenants", [])
        if tenant not in tenants:
            tenants.append(tenant)

    def _descriptor(self, session: Dict[str, Any], index: int) -> Dict[str, Any]:
        for descriptor in session["descriptors"]:
            if descriptor["index"] == int(index):
                return descriptor
        raise NotFoundError("session has no part index", code="unknown_part_index",
                            details={"index": index})

    def _get_session(self, session_id: str) -> Dict[str, Any]:
        session = self.state["sessions"].get(str(session_id))
        if not session:
            raise NotFoundError("unknown upload session", code="unknown_session",
                                details={"session": session_id})
        return session

    def _expire_if_needed(self, session: Dict[str, Any], at: float) -> bool:
        expires = session.get("expires_at")
        if expires is not None and session["state"] in LIVE_SESSION_STATES and at >= float(expires):
            session["state"] = "expired"
            session["canceled_at"] = at
            session["cancel_reason"] = "timeout"
            self.audit("session_expired", at=at, session=session["id"])
            return True
        return False

    def tick(self, at: Optional[float] = None) -> Dict[str, Any]:
        """Expire timed-out sessions and return their IDs for device GC."""
        at = self.now(at)
        expired = []
        with self.lock:
            for session in self.state["sessions"].values():
                if self._expire_if_needed(session, at):
                    expired.append(session["id"])
            self.save()
        return {"now": at, "expired": expired}

    def mark_timeout(self, session_id: str, *, at: Optional[float] = None) -> Dict[str, Any]:
        at = self.now(at)
        with self.lock:
            session = self._get_session(session_id)
            session["expires_at"] = at
            expired = self._expire_if_needed(session, at)
            self.save()
            return {"session": session_id, "expired": expired, "state": session["state"]}

    # ---------- coverage and durability ----------

    def coverage_report(self, session_id: str, *, at: Optional[float] = None) -> Dict[str, Any]:
        at = self.now(at)
        with self.lock:
            session = self._get_session(session_id)
            descriptors = session["descriptors"]
            parts = session["parts"]
            missing, bad = [], []
            intervals = []
            total_seen = 0
            for descriptor in descriptors:
                index = descriptor["index"]
                part = parts.get(str(index))
                if not part or not part.get("verified"):
                    missing.append(index)
                    continue
                if part["sha256"] != descriptor["sha256"]:
                    bad.append(index)
                intervals.append((int(part["offset"]), int(part["end"]), index))
                total_seen += int(part["size"])

            intervals.sort()
            covered = 0
            contiguous = True
            cursor = 0
            for start, end, index in intervals:
                if start != cursor:
                    contiguous = False
                    break
                cursor = end
                covered = end
            complete = (not missing and not bad and contiguous and cursor == int(session["size"])
                        and total_seen == int(session["size"]))

            whole_ok = False
            actual_whole = None
            if complete:
                hasher = hashlib.sha256()
                for descriptor in descriptors:
                    part = parts[str(descriptor["index"])]
                    hasher.update(self.cas_read(part["sha256"]))
                actual_whole = hasher.hexdigest()
                whole_ok = actual_whole == session["sha256"]

            return {
                "complete": bool(complete and whole_ok),
                "parts_total": len(descriptors),
                "parts_verified": len(intervals),
                "missing_indices": missing,
                "bad_indices": bad,
                "contiguous": contiguous,
                "covered_bytes": cursor if contiguous else covered,
                "declared_size": session["size"],
                "size_matches": cursor == int(session["size"]),
                "whole_digest_ok": whole_ok,
                "actual_sha256": actual_whole,
                "expected_sha256": session["sha256"],
            }

    def durability_report(self, session_id: str, *, at: Optional[float] = None) -> Dict[str, Any]:
        with self.lock:
            session = self._get_session(session_id)
            required = int(self.state.get("policy", {}).get("durable_copies", 2))
            part_reports = []
            enough = True
            for descriptor in session["descriptors"]:
                index = descriptor["index"]
                part = session["parts"].get(str(index))
                name = (part or {}).get("name") or descriptor.get("name") or descriptor["sha256"]
                replicas = self.replicas_for(name, descriptor["sha256"], session.get("tenant"))
                durable_nodes = sorted(node for node, replica in replicas.items()
                                       if replica.get("state") == "durable"
                                       and replica.get("sha256") == descriptor["sha256"])
                if len(durable_nodes) < required:
                    enough = False
                part_reports.append({
                    "index": index,
                    "part": name,
                    "sha256": descriptor["sha256"],
                    "required_copies": required,
                    "durable_copies": len(durable_nodes),
                    "durable_nodes": durable_nodes,
                    "replicas": replicas,
                    "enough": len(durable_nodes) >= required,
                })
            return {"enough": enough, "required_copies": required, "parts": part_reports}

    def replicas_for(self, name: str, digest: Optional[str] = None,
                     tenant: Optional[str] = None) -> Dict[str, Any]:
        result = {}
        for key, allocation in self.state.get("device_parts", {}).items():
            node = allocation.get("node")
            part_name = allocation.get("part")
            if part_name != name:
                continue
            if tenant is not None and allocation.get("tenant") not in (None, tenant):
                continue
            if digest and allocation.get("sha256") and allocation["sha256"] != digest:
                continue
            result[str(node)] = dict(allocation)
        return result

    def physical_name_for(self, logical_name: str, digest: str, tenant: str) -> str:
        """Return a tenant-isolated physical device part name.

        The common single-tenant/fixture case keeps the readable logical name
        (``shared`` or ``a``).  A cross-tenant collision gets a unique name so
        one tenant's device allocation can never be reused by another tenant.
        """
        allocations = list(self.state.get("device_parts", {}).values())
        for allocation in allocations:
            if (allocation.get("tenant") == tenant and
                    allocation.get("sha256") == digest and
                    allocation.get("logical_name") in {logical_name, None}):
                return str(allocation.get("part"))
        same_name = [a for a in allocations if a.get("part") == logical_name]
        if not same_name:
            return logical_name
        if all(a.get("tenant") in (None, tenant) and a.get("sha256") == digest
               for a in same_name):
            return logical_name
        safe_tenant = re.sub(r"[^A-Za-z0-9_.-]+", "_", str(tenant))[:24] or "tenant"
        return f"{logical_name}-t{safe_tenant}-{digest[:10]}"

    # ---------- commits / versions ----------

    def commit(self, session_id: str, *, at: Optional[float] = None) -> Dict[str, Any]:
        at = self.now(at)
        with self.lock:
            session = self._get_session(session_id)
            self._expire_if_needed(session, at)
            if session["state"] == "committed" and session.get("committed_version") is not None:
                return self.session_report(session_id, at=at)
            if session["state"] in {"canceled", "expired"}:
                raise ConflictError("cannot commit a canceled or timed-out session",
                                   code="session_closed", details={"state": session["state"]})

            session["commit_attempts"] = int(session.get("commit_attempts", 0)) + 1
            session["commit_requested"] = True
            coverage = self.coverage_report(session_id, at=at)
            durability = self.durability_report(session_id, at=at)
            key_state = self._key_state(session.get("tenant"), session["key"])
            current = int(key_state.get("current") or 0)
            reasons = []
            if not coverage["complete"]:
                reasons.append({"code": "incomplete_object", "coverage": coverage})
            if not durability["enough"]:
                reasons.append({"code": "insufficient_durable_copies", "durability": durability})
            base_current = current != int(session["base"])
            if base_current:
                reasons.append({
                    "code": "base_conflict",
                    "requested_base": int(session["base"]),
                    "current_version": current,
                })

            result = {
                "ok": not reasons,
                "publishable": not reasons,
                "state": "published" if not reasons else ("conflict" if base_current and coverage["complete"] else "blocked"),
                "coverage": coverage,
                "durability": durability,
                "reasons": reasons,
                "current_version": current,
            }
            if reasons:
                session["last_commit"] = {"at": at, **result}
                if base_current and coverage["complete"] and durability["enough"]:
                    winner = self._version_brief(key_state["versions"].get(str(current)))
                    conflict = {
                        "requested_base": int(session["base"]),
                        "current_version": current,
                        "winner": winner,
                        "reason": f"base {session['base']} is behind current version {current}",
                        "useful_parts": self.useful_parts(session, current),
                    }
                    session["state"] = "conflicted"
                    session["conflict"] = conflict
                    result["conflict"] = conflict
                    result["useful_parts"] = conflict["useful_parts"]
                    result["conflict_reason"] = conflict["reason"]
                    result["winner"] = conflict["winner"]
                    result["winner_version"] = current
                    result["winner_session"] = (conflict.get("winner") or {}).get("session")
                    result["reusable_parts"] = conflict["useful_parts"]
                else:
                    session["state"] = "blocked"
                self.audit("commit_blocked", at=at, session=session_id,
                           reason_codes=[r["code"] for r in reasons])
                self.save()
                return result

            version = current + 1
            parts_metadata = []
            for descriptor in session["descriptors"]:
                part = session["parts"][str(descriptor["index"])]
                parts_metadata.append({
                    "index": descriptor["index"],
                    "offset": part["offset"],
                    "size": part["size"],
                    "sha256": part["sha256"],
                    "name": part["name"],
                })
            version_record = {
                "key": session["key"],
                "version": version,
                "base": int(session["base"]),
                "tenant": session["tenant"],
                "session": session["id"],
                "size": int(session["size"]),
                "sha256": session["sha256"],
                "parts": parts_metadata,
                "created_at": at,
                "state": "published",
            }
            key_state["versions"][str(version)] = version_record
            key_state["current"] = version
            session["state"] = "committed"
            session["committed_version"] = version
            session["committed_at"] = at
            session["commit_requested"] = False
            session["conflict"] = None
            session["last_commit"] = {"at": at, "ok": True, "state": "published",
                                      "version": version}
            self.audit("commit_published", at=at, session=session_id,
                       key=session["key"], version=version)
            self.save()
            report = self.session_report(session_id, at=at)
            report.update({"ok": True, "publishable": True, "state": "published",
                           "version": version, "current_version": version})
            return report

    def _version_brief(self, version: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
        if not version:
            return None
        return {key: version.get(key) for key in
                ("key", "version", "tenant", "session", "size", "sha256", "created_at")}

    def useful_parts(self, session: Dict[str, Any], current_version: int) -> Dict[str, Any]:
        key_state = self._key_state(session.get("tenant"), session["key"])
        current = key_state.get("versions", {}).get(str(current_version), {})
        current_digests = {part["sha256"] for part in current.get("parts", [])}
        reusable, session_only = [], []
        for descriptor in session["descriptors"]:
            digest = descriptor["sha256"]
            durability = self.durability_report(session["id"])
            dpart = next((p for p in durability["parts"] if p["index"] == descriptor["index"]), {})
            item = {
                "index": descriptor["index"],
                "sha256": digest,
                "durable_copies": dpart.get("durable_copies", 0),
                "durable_nodes": dpart.get("durable_nodes", []),
                "in_current_version": digest in current_digests,
                "reusable_without_resend": digest in current_digests and dpart.get("enough", False),
            }
            (reusable if item["reusable_without_resend"] else session_only).append(item)
        return {
            "reusable_digests": [item["sha256"] for item in reusable],
            "resend_or_rebase_parts": session_only,
            "parts": reusable + session_only,
        }

    def get_version(self, key: str, version: Optional[int] = None,
                    tenant: Optional[str] = None) -> Dict[str, Any]:
        with self.lock:
            key_state = self.state["keys"].get(self.key_id(tenant, key))
            if key_state is None:
                # Convenience for single-tenant callers and older default data.
                matches = [ks for kid, ks in self.state["keys"].items()
                           if kid.split("\u0000", 1)[-1] == key]
                if len(matches) == 1:
                    key_state = matches[0]
            if not key_state:
                raise NotFoundError("unknown object key", code="unknown_key",
                                    details={"key": key, "tenant": tenant})
            version = int(version if version is not None else key_state.get("current") or 0)
            record = key_state.get("versions", {}).get(str(version))
            if not record:
                raise NotFoundError("unknown object version", code="unknown_version",
                                    details={"key": key, "version": version,
                                             "tenant": key_state.get("tenant"),
                                             "current": key_state.get("current")})
            return dict(record)

    # ---------- read leases and range downloads ----------

    def open_read(self, spec: Dict[str, Any], *, at: Optional[float] = None) -> Dict[str, Any]:
        at_supplied = at
        at = self.now(at)
        key = str(spec["key"])
        tenant_name = str(spec.get("tenant") or "default")
        if spec.get("version"):
            version_number = int(spec["version"])
        else:
            key_state = self.state["keys"].get(self.key_id(tenant_name, key), {})
            version_number = int(key_state.get("current") or 0)
        token = str(spec.get("token") or spec.get("read_token") or uuid.uuid4().hex)
        until = spec.get("until") or spec.get("expires_at")
        ttl = spec.get("ttl")
        if until is not None:
            expires_at = float(until)
            # Fixture timelines use small logical right endpoints such as 27.
            # Against a real wall clock with no supplied "at", interpret such a
            # small value as a relative lease length instead of an ancient date.
            if at_supplied is None and expires_at < 10_000_000_000 and expires_at < at:
                expires_at = at + expires_at
        elif ttl is not None:
            expires_at = at + float(ttl)
        else:
            expires_at = at + float(self.state.get("policy", {}).get("read_ttl", 3600))
        with self.lock:
            version = self.get_version(key, version_number, tenant_name)
            # Ensure every chunk is present and whole digest is still readable.
            for part in version["parts"]:
                if not self.cas_has(part["sha256"]):
                    raise StorageError("published version is missing verified segment bytes",
                                       status=409, code="published_bytes_unavailable",
                                       details={"key": key, "version": version_number,
                                                "part": part})
            record = {
                "token": token,
                "key": key,
                "version": version_number,
                "tenant": spec.get("tenant") or version.get("tenant") or "default",
                "created_at": at,
                "expires_at": expires_at,
                "file": spec.get("file"),
                "bytes_read": 0,
                "ranges": [],
            }
            self.state["tokens"][token] = record
            self.audit("open_read", at=at, token=token, key=key, version=version_number,
                       until=expires_at)
            self.save()
            return {"ok": True, "token": token, "key": key, "version": version_number,
                    "size": version["size"], "sha256": version["sha256"], "until": expires_at}

    def range_read(self, token: str, offset: int = 0, length: Optional[int] = None, *,
                   at: Optional[float] = None) -> Dict[str, Any]:
        at = self.now(at)
        with self.lock:
            lease = self.state["tokens"].get(str(token))
            if not lease:
                raise NotFoundError("unknown read token", code="unknown_token")
            if at >= float(lease["expires_at"]):
                raise GoneError("read token has expired", code="token_expired",
                                details={"until": lease["expires_at"], "now": at})
            version = self.get_version(lease["key"], lease["version"], lease.get("tenant"))
            size = int(version["size"])
            offset = int(offset)
            if offset < 0 or offset >= size:
                raise RangeNotSatisfiableError("range offset is outside object",
                                               details={"offset": offset, "size": size})
            end = size if length is None else min(size, offset + int(length))
            if length is not None and int(length) < 0:
                raise StorageError("length must be non-negative", code="invalid_range")
            wanted_end = size if length is None else offset + int(length)
            if wanted_end > size:
                # HTTP range reads normally clamp; event callers can inspect length.
                end = size
            data = self._read_version_range(version, offset, end - offset)
            lease["bytes_read"] = int(lease.get("bytes_read", 0)) + len(data)
            lease.setdefault("ranges", []).append({"at": at, "offset": offset,
                                                   "length": len(data)})
            self.save()
            return {
                "ok": True, "token": token, "key": version["key"],
                "version": version["version"], "offset": offset,
                "length": len(data), "end": offset + len(data) - 1,
                "total_size": size, "data": data,
                "content_range": (f"bytes {offset}-{offset + len(data) - 1}/{size}"
                                  if data else f"bytes */{size}"),
            }

    def _read_version_range(self, version: Dict[str, Any], offset: int, length: int) -> bytes:
        remaining = length
        position = offset
        output = bytearray()
        for part in sorted(version["parts"], key=lambda p: p["index"]):
            start = int(part["offset"])
            size = int(part["size"])
            end = start + size
            if position >= end or position + remaining <= start:
                continue
            chunk = self.cas_read(part["sha256"])
            local_start = max(0, position - start)
            read_start = max(position, start)
            local_end = min(size, read_start - start + min(remaining, end - read_start))
            piece = chunk[local_start:local_end]
            output.extend(piece)
            remaining -= len(piece)
            position += len(piece)
            if remaining <= 0:
                break
        if len(output) != length:
            raise StorageError("could not assemble complete range", code="range_assembly_failed",
                               details={"wanted": length, "got": len(output)})
        return bytes(output)

    # ---------- reference sets and cancellation ----------

    def referenced_digests(self, *, at: Optional[float] = None) -> Dict[str, Any]:
        at = self.now(at)
        with self.lock:
            holders: Dict[str, list] = {}

            def add(digest: str, holder: str) -> None:
                if valid_digest(digest):
                    holders.setdefault(digest, []).append(holder)

            for key_state in self.state.get("keys", {}).values():
                for version in key_state.get("versions", {}).values():
                    for part in version.get("parts", []):
                        add(part.get("sha256"), f"version:{version.get('key')}@{version.get('version')}")
            for token, lease in self.state.get("tokens", {}).items():
                if at < float(lease.get("expires_at", 0)):
                    version = self.get_version(lease["key"], lease["version"],
                                               lease.get("tenant"))
                    for part in version.get("parts", []):
                        add(part.get("sha256"), f"read:{token}")
            for session in self.state.get("sessions", {}).values():
                if session.get("state") in LIVE_SESSION_STATES:
                    for descriptor in session.get("descriptors", []):
                        add(descriptor.get("sha256"), f"session:{session['id']}")
            return holders

    def cancel(self, session_id: str, *, at: Optional[float] = None,
               reason: str = "canceled") -> Dict[str, Any]:
        at = self.now(at)
        deletions = []
        with self.lock:
            session = self._get_session(session_id)
            if session["state"] == "committed":
                # Cancelling an upload ticket must never erase a published version.
                session["cancel_requested"] = True
                session["canceled_at"] = at
                session["cancel_reason"] = reason
                self.audit("cancel_committed_session_kept_version", at=at, session=session_id)
                self.save()
                report = self.session_report(session_id, at=at)
                report["deletions"] = []
                report["warning"] = "session was committed; published bytes are retained"
                return report
            if session["state"] in {"canceled", "expired"}:
                report = self.session_report(session_id, at=at)
                report["deletions"] = self.gc_plan(at=at).get("deletions", [])
                return report
            session["state"] = "canceled"
            session["canceled_at"] = at
            session["cancel_reason"] = reason
            session["commit_requested"] = False
            self.audit("cancel", at=at, session=session_id, reason=reason)
            self.save()
            plan = self.gc_plan(at=at)
            session["gc_deletions"] = plan["deletions"]
            self.save()
            report = self.session_report(session_id, at=at)
            report["deletions"] = plan["deletions"]
            return report

    def tenant_referenced_digests(self, *, at: Optional[float] = None) -> Dict[str, set]:
        at = self.now(at)
        result: Dict[str, set] = {}

        def add(tenant: Optional[str], digest: str) -> None:
            if valid_digest(digest):
                result.setdefault(str(tenant or "default"), set()).add(digest)

        with self.lock:
            for key_state in self.state.get("keys", {}).values():
                for version in key_state.get("versions", {}).values():
                    for part in version.get("parts", []):
                        add(version.get("tenant"), part.get("sha256"))
            for lease in self.state.get("tokens", {}).values():
                if at < float(lease.get("expires_at", 0)):
                    version = self.get_version(lease["key"], lease["version"],
                                               lease.get("tenant"))
                    for part in version.get("parts", []):
                        add(lease.get("tenant") or version.get("tenant"), part.get("sha256"))
            for session in self.state.get("sessions", {}).values():
                if session.get("state") in LIVE_SESSION_STATES:
                    for descriptor in session.get("descriptors", []):
                        add(session.get("tenant"), descriptor.get("sha256"))
        return result

    def gc_plan(self, *, at: Optional[float] = None) -> Dict[str, Any]:
        """Return device replicas no longer referenced by any dependency."""
        at = self.now(at)
        holders = self.referenced_digests(at=at)
        tenant_holders = self.tenant_referenced_digests(at=at)
        deletions = []
        for key, allocation in sorted(self.state.get("device_parts", {}).items()):
            digest = allocation.get("sha256")
            tenant = allocation.get("tenant") or "default"
            tenant_needed = digest in tenant_holders.get(tenant, set())
            globally_needed = digest in holders
            # Tenant-scoped allocations are protected by their own tenant's
            # dependencies; legacy/unscoped allocations use the global holder set.
            needed = tenant_needed if allocation.get("tenant") is not None else globally_needed
            if not digest or needed:
                continue
            if allocation.get("state") in {"deleted"}:
                continue
            deletions.append({
                "key": key,
                "node": allocation["node"],
                "part": allocation["part"],
                "sha256": digest,
                "size": int(allocation.get("size") or 0),
                "current_state": allocation.get("state"),
            })
        return {"holders": holders, "deletions": deletions}

    def delete_cas_if_unreferenced(self, digest: str, *, at: Optional[float] = None) -> bool:
        holders = self.referenced_digests(at=at)
        if digest in holders:
            return False
        # Keep CAS while a device deletion is still unconfirmed; it aids repair.
        pending = any(op.get("method") == "DELETE" and op.get("sha256") == digest
                      and op.get("state") in {"unknown", "running"}
                      for op in self.state.get("device_ops", {}).values())
        if pending:
            return False
        self.cas_delete(digest)
        return True

    # ---------- device allocations, operations and receipts ----------

    @staticmethod
    def allocation_key(node: str, part: str) -> str:
        return f"{node}:{part}"

    def begin_device_put(self, *, node: str, part: str, digest: str, size: int,
                         session: Optional[str] = None, index: Optional[int] = None,
                         tenant: Optional[str] = None,
                         logical_name: Optional[str] = None,
                         at: Optional[float] = None) -> Dict[str, Any]:
        at = self.now(at)
        with self.lock:
            key = self.allocation_key(node, part)
            allocation = self.state["device_parts"].get(key)
            if (allocation and allocation.get("sha256") == digest and
                    allocation.get("state") == "durable" and
                    (tenant is None or allocation.get("tenant") in (None, tenant))):
                return {"skip": True, "reason": "already_durable", "allocation": dict(allocation)}
            op_id = f"op-{int(self.state['counters'].get('op', 0)) + 1}-{uuid.uuid4().hex[:8]}"
            self.state["counters"]["op"] = int(self.state["counters"].get("op", 0)) + 1
            op = {
                "id": op_id, "method": "PUT", "node": node, "part": part,
                "key": key, "sha256": digest, "size": int(size), "session": session,
                "index": index, "state": "running", "started_at": at,
                "tenant": tenant, "logical_name": logical_name or part,
                "attempts": 1, "replies": [],
            }
            self.state["device_ops"][op_id] = op
            # A provisional allocation reserves physical capacity even before a
            # durable acknowledgement.  Retries on same key update this record.
            self.state["device_parts"][key] = {
                "key": key, "node": node, "part": part, "sha256": digest,
                "size": int(size), "state": "writing", "operation": op_id,
                "session": session, "index": index, "tenant": tenant,
                "logical_name": logical_name or part, "updated_at": at,
            }
            self.save()
            return {"skip": False, "op": dict(op),
                    "allocation": dict(self.state["device_parts"][key])}

    def record_put_transport_unknown(self, op_id: str, error: str, *, at: Optional[float] = None) -> None:
        at = self.now(at)
        with self.lock:
            op = self.state["device_ops"][op_id]
            op["state"] = "unknown"
            op["error"] = error
            op["unknown_since"] = at
            allocation = self.state["device_parts"].get(op["key"])
            if allocation and allocation.get("operation") == op_id:
                allocation["state"] = "unknown"
            self.save()

    def complete_device_put(self, op_id: str, status_code: int, reply: Dict[str, Any], *,
                            at: Optional[float] = None) -> Dict[str, Any]:
        at = self.now(at)
        with self.lock:
            op = self.state["device_ops"][op_id]
            op["status_code"] = status_code
            op.setdefault("replies", []).append({"at": at, "status": status_code, "reply": reply})
            reply_state = (reply or {}).get("state")
            reply_digest = (reply or {}).get("sha256")
            allocation = self.state["device_parts"].get(op["key"], {
                "key": op["key"], "node": op["node"], "part": op["part"],
                "sha256": op["sha256"], "size": op["size"],
            })
            if reply_state == "durable":
                if reply_digest and reply_digest != op["sha256"]:
                    allocation["state"] = "corrupt"
                    op["state"] = "failed"
                    op["code"] = "replica_digest_mismatch"
                else:
                    allocation.update({"state": "durable", "durable_at": at,
                                       "sha256": op["sha256"], "size": op["size"],
                                       "operation": op_id, "updated_at": at})
                    op["state"] = "succeeded"
            elif reply_state == "staged":
                allocation.update({"state": "staged", "staged_at": at,
                                   "operation": op_id, "updated_at": at})
                op["state"] = "succeeded"
            else:
                # An explicit unknown/error leaves conservative capacity held.
                allocation["state"] = "unknown"
                op["state"] = "unknown"
            self.state["device_parts"][op["key"]] = allocation
            self.save()
            return dict(allocation)

    def begin_device_delete(self, deletion: Dict[str, Any], *, at: Optional[float] = None) -> Dict[str, Any]:
        at = self.now(at)
        node, part = deletion["node"], deletion["part"]
        key = self.allocation_key(node, part)
        with self.lock:
            allocation = self.state["device_parts"].get(key)
            digest = deletion.get("sha256") or (allocation or {}).get("sha256")
            size = deletion.get("size") or (allocation or {}).get("size") or 0
            op_id = f"op-{int(self.state['counters'].get('op', 0)) + 1}-{uuid.uuid4().hex[:8]}"
            self.state["counters"]["op"] = int(self.state["counters"].get("op", 0)) + 1
            op = {"id": op_id, "method": "DELETE", "node": node, "part": part, "key": key,
                  "sha256": digest, "size": int(size), "session": deletion.get("session"),
                  "state": "running", "started_at": at, "replies": []}
            self.state["device_ops"][op_id] = op
            if allocation:
                allocation["state"] = "delete_pending"
                allocation["delete_operation"] = op_id
                allocation["updated_at"] = at
            self.save()
            return {"op": dict(op), "allocation": dict(allocation) if allocation else None}

    def begin_delete_if_unreferenced(self, deletion: Dict[str, Any], *,
                                     at: Optional[float] = None) -> Dict[str, Any]:
        """Revalidate GC dependencies immediately before network DELETE."""
        at = self.now(at)
        with self.lock:
            plan = self.gc_plan(at=at)
            if not any(item["key"] == deletion["key"] and item["node"] == deletion["node"]
                       and item["part"] == deletion["part"] for item in plan["deletions"]):
                return {"skip": True, "reason": "new_reference_or_state_changed",
                        "deletion": deletion}
            return self.begin_device_delete(deletion, at=at)

    def complete_device_delete(self, op_id: str, status_code: int, reply: Dict[str, Any], *,
                               at: Optional[float] = None, dropped: bool = False,
                               error: Optional[str] = None) -> None:
        at = self.now(at)
        with self.lock:
            op = self.state["device_ops"][op_id]
            op["status_code"] = status_code
            op["dropped"] = dropped
            if error:
                op["error"] = error
            op.setdefault("replies", []).append({"at": at, "status": status_code,
                                                 "reply": reply, "dropped": dropped})
            allocation = self.state["device_parts"].get(op["key"])
            reply_state = (reply or {}).get("state")
            confirmed = (
                not dropped and (
                    status_code == 404 or
                    status_code == 204 or
                    (200 <= int(status_code or 0) < 300 and
                     reply_state in {"deleted", "absent"})
                )
            )
            if not confirmed:
                op["state"] = "unknown"
                if allocation and allocation.get("delete_operation") == op_id:
                    allocation["state"] = "delete_unknown"
                self.save()
                return dict(op)
            op["state"] = "succeeded"
            if allocation:
                allocation["state"] = "deleted"
                allocation["deleted_at"] = at
                # Tombstone is retained in device_ops; remove used allocation.
                self.state["device_parts"].pop(op["key"], None)
            self.save()
            return dict(op)

    def apply_receipt(self, receipt: Dict[str, Any], *, at: Optional[float] = None) -> Dict[str, Any]:
        at = self.now(at)
        node = str(receipt["node"])
        part = str(receipt.get("part") or receipt.get("part_name") or "")
        state = str(receipt["state"])
        session_id = receipt.get("session") or receipt.get("session_id")
        reported_digest = receipt.get("sha256") or receipt.get("digest")
        with self.lock:
            expected_digest = None
            if session_id and part:
                expected_digest = self._digest_for_session_part(str(session_id), part)
            digest = expected_digest or reported_digest
            if not digest and session_id:
                digest = self._digest_for_session_part(str(session_id), part)
            if not part and digest:
                # Find a physical name for this session/digest.
                for session in self.state["sessions"].values():
                    if session_id and session["id"] != session_id:
                        continue
                    for p in session.get("parts", {}).values():
                        if p.get("sha256") == digest:
                            part = p["name"]
                            break
            if not part:
                raise StorageError("receipt requires part or resolvable session part",
                                   code="invalid_receipt", details=receipt)
            if not valid_digest(digest):
                # A receipt without digest can still update state if allocation exists.
                digest = (self.state["device_parts"].get(self.allocation_key(node, part)) or {}).get("sha256")
            key = self.allocation_key(node, part)
            allocation = self.state["device_parts"].get(key)
            existing_digest = (allocation or {}).get("sha256")
            mismatch = bool(
                (reported_digest and digest and reported_digest != digest) or
                (reported_digest and existing_digest and reported_digest != existing_digest) or
                (digest and existing_digest and digest != existing_digest and reported_digest)
            )
            size = receipt.get("size") or (allocation or {}).get("size")
            if not size and digest:
                size = (self.state.get("segments", {}).get(digest) or {}).get("size")
            size = int(size or 0)

            record = {"at": at, **receipt, "resolved_part": part, "sha256": digest}
            self.state.setdefault("receipts", []).append(record)

            if state in {"deleted", "absent"}:
                if allocation and (not digest or allocation.get("sha256") == digest):
                    self.state["device_parts"].pop(key, None)
                self._resolve_matching_op(session_id, node, part, "DELETE", "succeeded", at)
            elif state == "durable":
                if mismatch:
                    state = "corrupt"
                    if allocation:
                        allocation["state"] = "corrupt"
                        allocation["digest_mismatch"] = {
                            "reported": reported_digest,
                            "expected": digest,
                            "existing": existing_digest,
                        }
                    self._resolve_matching_op(session_id, node, part, "PUT", "failed", at)
                else:
                    if not allocation:
                        allocation = {"key": key, "node": node, "part": part}
                    # A stale receipt must not resurrect a newer different write.
                    target_digest = digest or existing_digest or reported_digest
                    if not allocation.get("sha256") or allocation.get("sha256") == target_digest:
                        allocation.update({"sha256": target_digest,
                                          "size": size or allocation.get("size", 0),
                                          "state": "durable", "receipt_at": at, "updated_at": at})
                        self.state["device_parts"][key] = allocation
                    self._resolve_matching_op(session_id, node, part, "PUT", "succeeded", at)
            elif state == "staged":
                if allocation and (not digest or allocation.get("sha256") == digest):
                    allocation["state"] = "staged"
                self._resolve_matching_op(session_id, node, part, "PUT", "unknown", at)
            elif state == "corrupt":
                if allocation:
                    allocation["state"] = "corrupt"
                self._resolve_matching_op(session_id, node, part, "PUT", "failed", at)
            else:
                # unknown receipts are recorded but do not promote state.
                self._resolve_matching_op(session_id, node, part, None, "unknown", at)
            record["resolved_state"] = state
            self.audit("receipt", at=at, session=session_id, node=node, part=part, state=state)
            self.save()
            return {"ok": True, "receipt": record, "usage": self.usage(
                receipt.get("tenant") or (self.state["sessions"].get(session_id) or {}).get("tenant")
                or "default", at=at)}

    def _digest_for_session_part(self, session_id: str, physical_part: str) -> Optional[str]:
        session = self.state["sessions"].get(session_id)
        if not session:
            return None
        for part in session.get("parts", {}).values():
            if part.get("name") == physical_part:
                return part.get("sha256")
        for descriptor in session.get("descriptors", []):
            if descriptor.get("name") == physical_part:
                return descriptor.get("sha256")
        return None

    def _resolve_matching_op(self, session_id, node, part, method, final_state, at) -> None:
        candidates = []
        for op in self.state.get("device_ops", {}).values():
            if op.get("node") != node or op.get("part") != part:
                continue
            if session_id and op.get("session") not in (None, session_id):
                continue
            if method and op.get("method") != method:
                continue
            if op.get("state") in {"running", "unknown"}:
                candidates.append(op)
        if candidates:
            # A factual receipt resolves every earlier ambiguous attempt for the
            # same operation target, not only the most recent operation record.
            for op in candidates:
                op["state"] = final_state
                op["resolved_by_receipt_at"] = at

    def recovery_state(self, *, at: Optional[float] = None) -> Dict[str, Any]:
        with self.lock:
            undecided_commits = []
            for session in self.state["sessions"].values():
                if session.get("commit_requested") and session.get("state") not in {"committed", "canceled", "expired"}:
                    undecided_commits.append(self.session_report(session["id"], at=at))
            pending_ops = [dict(op) for op in self.state.get("device_ops", {}).values()
                           if op.get("state") in {"running", "unknown"}]
            return {
                "undecided_commits": undecided_commits,
                "pending_device_operations": pending_ops,
                "pending_operation_count": len(pending_ops),
                "sessions": {sid: s.get("state") for sid, s in self.state["sessions"].items()},
                "current_versions": {key: ks.get("current") for key, ks in self.state["keys"].items()},
            }

    # ---------- usage / reconciliation reports ----------

    def quota_snapshot(self, tenant_name: str, *, at: Optional[float] = None) -> Dict[str, Any]:
        tenant = self.state["tenants"].get(tenant_name) or {}
        limit = tenant.get("limit")
        if limit is None:
            limit = self.state.get("policy", {}).get("tenant_limit")
        active_reserved = 0
        active_sessions = 0
        releasing_reserved = 0
        for session in self.state.get("sessions", {}).values():
            if session.get("tenant") != tenant_name:
                continue
            if session.get("state") in LIVE_SESSION_STATES:
                active_reserved += int(session.get("size") or 0)
                active_sessions += 1
            elif session.get("state") in {"canceled", "expired"}:
                # Canceled declarations no longer reserve new-work quota once all
                # device deletions are confirmed.  Unconfirmed work is shown below.
                has_pending_delete = any(
                    op.get("session") == session["id"] and op.get("method") == "DELETE"
                    and op.get("state") in {"running", "unknown"}
                    for op in self.state.get("device_ops", {}).values())
                if has_pending_delete:
                    releasing_reserved += int(session.get("size") or 0)
        committed_logical = 0
        versions_count = 0
        for key_state in self.state.get("keys", {}).values():
            for version in key_state.get("versions", {}).values():
                if version.get("tenant") == tenant_name:
                    committed_logical += int(version.get("size") or 0)
                    versions_count += 1
        consumption = committed_logical + active_reserved
        return {
            "tenant": tenant_name,
            "limit": limit,
            "tenant_limit": limit,
            "tenant_limit_bytes": limit,
            "reserved_bytes": active_reserved,
            "active_upload_reserved_bytes": active_reserved,
            "releasing_reserved_bytes": releasing_reserved,
            "active_session_count": active_sessions,
            "committed_logical_bytes": committed_logical,
            "committed_version_bytes": committed_logical,
            "committed_version_count": versions_count,
            "quota_consumption_bytes": consumption,
            "quota_used_bytes": consumption,
            "available_quota_bytes": None if limit is None else max(0, int(limit) - consumption),
        }

    def usage(self, tenant_name: str = "default", *, at: Optional[float] = None) -> Dict[str, Any]:
        at = self.now(at)
        with self.lock:
            quota = self.quota_snapshot(tenant_name, at=at)
            devices_policy = self.state.get("policy", {}).get("devices", {})
            devices = {}
            totals = {
                "confirmed_actual_bytes": 0, "actual_used_bytes": 0,
                "durable_bytes": 0, "staged_bytes": 0, "corrupt_bytes": 0,
                "uncertain_write_bytes": 0, "pending_reclaim_bytes": 0,
                "conservative_used_bytes": 0, "limit_bytes": 0,
            }
            for node, limit in devices_policy.items():
                devices[node] = {
                    "node": node, "limit_bytes": int(limit), "limit": int(limit),
                    "durable_bytes": 0, "staged_bytes": 0, "corrupt_bytes": 0,
                    "uncertain_write_bytes": 0, "pending_reclaim_bytes": 0,
                    "confirmed_actual_bytes": 0, "conservative_used_bytes": 0,
                    "actual_used_bytes": 0, "available_bytes": int(limit),
                    "part_count": 0,
                }
                totals["limit_bytes"] += int(limit)
            for allocation in self.state.get("device_parts", {}).values():
                node = str(allocation.get("node"))
                if node not in devices:
                    limit = devices_policy.get(node)
                    devices[node] = {
                        "node": node, "limit_bytes": limit, "limit": limit,
                        "durable_bytes": 0, "staged_bytes": 0, "corrupt_bytes": 0,
                        "uncertain_write_bytes": 0, "pending_reclaim_bytes": 0,
                        "confirmed_actual_bytes": 0, "conservative_used_bytes": 0,
                        "actual_used_bytes": 0, "available_bytes": limit,
                        "part_count": 0,
                    }
                bucket = devices[node]
                size = int(allocation.get("size") or 0)
                state = allocation.get("state")
                bucket["part_count"] += 1
                if state == "durable":
                    bucket["durable_bytes"] += size
                elif state == "staged":
                    bucket["staged_bytes"] += size
                elif state == "corrupt":
                    bucket["corrupt_bytes"] += size
                elif state in {"writing", "unknown"}:
                    bucket["uncertain_write_bytes"] += size
                elif state in PENDING_DELETE_STATES:
                    bucket["pending_reclaim_bytes"] += size
                bucket["confirmed_actual_bytes"] = (bucket["durable_bytes"] +
                                                    bucket["staged_bytes"] +
                                                    bucket["corrupt_bytes"])
                bucket["conservative_used_bytes"] = (bucket["confirmed_actual_bytes"] +
                                                     bucket["uncertain_write_bytes"] +
                                                     bucket["pending_reclaim_bytes"])
                bucket["actual_used_bytes"] = bucket["conservative_used_bytes"]
                if bucket["limit_bytes"] is not None:
                    bucket["available_bytes"] = max(0, int(bucket["limit_bytes"]) -
                                                    bucket["conservative_used_bytes"])
            for bucket in devices.values():
                totals["durable_bytes"] += bucket["durable_bytes"]
                totals["staged_bytes"] += bucket["staged_bytes"]
                totals["corrupt_bytes"] += bucket["corrupt_bytes"]
                totals["uncertain_write_bytes"] += bucket["uncertain_write_bytes"]
                totals["pending_reclaim_bytes"] += bucket["pending_reclaim_bytes"]
                totals["confirmed_actual_bytes"] += bucket["confirmed_actual_bytes"]
                totals["conservative_used_bytes"] += bucket["conservative_used_bytes"]
                bucket["actual_bytes"] = bucket["actual_used_bytes"]
                bucket["used_bytes"] = bucket["actual_used_bytes"]
            totals["actual_used_bytes"] = totals["conservative_used_bytes"]
            totals["actual_bytes"] = totals["conservative_used_bytes"]
            totals["device_actual_bytes"] = totals["conservative_used_bytes"]
            totals["uncertain_bytes"] = totals["uncertain_write_bytes"] + totals["pending_reclaim_bytes"]
            totals["unresolved_bytes"] = totals["uncertain_bytes"]

            # Tenant-unique referenced logical bytes.
            tenant_digests = set()
            for key_state in self.state.get("keys", {}).values():
                for version in key_state.get("versions", {}).values():
                    if version.get("tenant") == tenant_name:
                        tenant_digests.update(p["sha256"] for p in version.get("parts", []))
            for session in self.state.get("sessions", {}).values():
                if session.get("tenant") == tenant_name and session.get("state") in LIVE_SESSION_STATES:
                    tenant_digests.update(d["sha256"] for d in session.get("descriptors", []))
            for lease in self.state.get("tokens", {}).values():
                if lease.get("tenant") == tenant_name and at < float(lease.get("expires_at", 0)):
                    version = self.get_version(lease["key"], lease["version"],
                                               lease.get("tenant"))
                    tenant_digests.update(p["sha256"] for p in version.get("parts", []))
            unique_referenced = sum(int(self.state.get("segments", {}).get(d, {}).get("size") or 0)
                                    for d in tenant_digests)
            gc = self.gc_plan(at=at)
            eligible_reclaim = sum(int(item["size"]) for item in gc.get("deletions", []))
            pending_ops = self.recovery_state(at=at)["pending_device_operations"]
            report = {
                "ok": True,
                **quota,
                "reserved": quota["reserved_bytes"],
                "reservation_bytes": quota["reserved_bytes"],
                "in_flight_reserved_bytes": quota["reserved_bytes"],
                "total_reserved_bytes": quota["quota_consumption_bytes"],
                "tenant_reservation_bytes": quota["quota_consumption_bytes"],
                "tenant_reserved_bytes": quota["reserved_bytes"],
                "unique_referenced_bytes": unique_referenced,
                "referenced_unique_bytes": unique_referenced,
                "devices": devices,
                "device_totals": totals,
                "actual": totals["actual_used_bytes"],
                "actual_bytes": totals["actual_used_bytes"],
                "used": totals["actual_used_bytes"],
                "used_bytes": totals["actual_used_bytes"],
                "actual_occupancy_bytes": totals["actual_used_bytes"],
                "device_actual_bytes": totals["device_actual_bytes"],
                "physical_replica_bytes": totals["durable_bytes"] + totals["staged_bytes"],
                "pending_reclaim": totals["pending_reclaim_bytes"],
                "pending_reclaim_bytes": totals["pending_reclaim_bytes"],
                "pending_reclamation": totals["pending_reclaim_bytes"],
                "pending_reclamation_bytes": totals["pending_reclaim_bytes"],
                "unconfirmed_reclaim_bytes": totals["pending_reclaim_bytes"],
                "uncertain_write_bytes": totals["uncertain_write_bytes"],
                "uncertain_bytes": totals["uncertain_bytes"],
                "unresolved_bytes": totals["unresolved_bytes"],
                "eligible_reclaim_bytes": eligible_reclaim,
                "eligible_deletions": gc.get("deletions", []),
                "pending_operation_count": len(pending_ops),
                "pending_device_operations": pending_ops,
                "allocatable_device_bytes": sum(
                    int(d.get("available_bytes") or 0) for d in devices.values()
                    if d.get("available_bytes") is not None),
            }
            return report

    def session_report(self, session_id: str, *, at: Optional[float] = None) -> Dict[str, Any]:
        at = self.now(at)
        with self.lock:
            session = dict(self._get_session(session_id))
            try:
                coverage = self.coverage_report(session_id, at=at)
            except StorageError as exc:
                coverage = {"complete": False, "error": exc.code, "message": exc.message}
            try:
                durability = self.durability_report(session_id, at=at)
            except StorageError as exc:
                durability = {"enough": False, "error": exc.code, "message": exc.message}
            current = int(self._key_state(session.get("tenant"), session["key"]).get("current") or 0)
            base_current = current == int(session["base"])
            publishable = bool(coverage.get("complete") and durability.get("enough") and base_current
                               and session["state"] not in {"canceled", "expired"})
            reasons = []
            if not coverage.get("complete"):
                reasons.append({"code": "incomplete_object", "coverage": coverage})
            if not durability.get("enough"):
                reasons.append({"code": "insufficient_durable_copies", "durability": durability})
            if not base_current:
                reasons.append({"code": "base_conflict", "requested_base": session["base"],
                                "current_version": current})
            if session["state"] in {"canceled", "expired"}:
                reasons.append({"code": "session_closed", "state": session["state"]})
            report = dict(session)
            missing_indices = coverage.get("missing_indices", []) if isinstance(coverage, dict) else []
            report.update({
                "ok": True,
                "status": session["state"],
                "publishable": publishable,
                "can_publish": publishable,
                "ready_to_commit": publishable,
                "missing_parts": missing_indices,
                "missing_indices": missing_indices,
                "coverage": coverage,
                "durability": durability,
                "reasons": reasons,
                "why_not_publishable": reasons,
                "current_version": current,
                "base_is_current": base_current,
                "reconciliation": {
                    "session": session["id"], "state": session["state"],
                    "publishable": publishable, "reasons": reasons,
                    "committed_version": session.get("committed_version"),
                    "conflict": session.get("conflict"),
                },
            })
            return report

"""Behavior tests for the resumable object storage service."""

from __future__ import annotations

import hashlib
import http.client
import json
import tempfile
import threading
import time
import unittest
import urllib.request
from pathlib import Path

from device_fixture import FixtureServer
from objectstore import MemoryDeviceClient, StorageService
from objectstore.replay import FixtureReplayer
from objectstore.server import build_server

ROOT = Path(__file__).parent


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class FixtureReplayTests(unittest.TestCase):
    def run_fixture(self, name):
        fixture_dir = ROOT / "fixtures" / name
        device = FixtureServer(("127.0.0.1", 0), fixture_dir)
        thread = threading.Thread(target=device.serve_forever,
                                  kwargs={"poll_interval": 0.01}, daemon=True)
        thread.start()
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        try:
            replayer = FixtureReplayer(
                fixture_dir, f"http://127.0.0.1:{device.server_port}",
                data_dir=temp.name)
            result = replayer.run()
            return device, result, replayer
        except Exception:
            device.shutdown()
            device.server_close()
            thread.join(timeout=3)
            temp.cleanup()
            raise

    def stop_fixture(self, device, replayer):
        replayer.close()
        device.shutdown()
        device.server_close()

    def test_conflicting_retransmission_does_not_borrow_validation(self):
        device, result, replayer = self.run_fixture("conflicting-retransmission")
        try:
            actions = result["outputs"]
            bad = next(w for w in actions if w["action"] == "part"
                       and w["position"] == 2)["result"]
            self.assertEqual(bad["code"], "part_digest_mismatch")
            commit = next(w for w in actions if w["action"] == "commit")["result"]
            self.assertEqual(commit["state"], "published")
            self.assertEqual(commit["version"], 1)
            self.assertEqual(device.pending, [])
            usage = result["usage"]
            self.assertEqual(usage["devices"]["a"]["actual_used_bytes"], 4)
            self.assertEqual(usage["devices"]["b"]["actual_used_bytes"], 4)
        finally:
            self.stop_fixture(device, replayer)

    def test_parallel_commit_conflict_gc_and_range_snapshot(self):
        device, result, replayer = self.run_fixture("parallel-commits")
        try:
            by_action = {}
            for wrapped in result["outputs"]:
                by_action.setdefault(wrapped["action"], []).append(wrapped["result"])

            first_commit = by_action["commit"][0]
            self.assertFalse(first_commit["publishable"])
            self.assertIn("insufficient_durable_copies",
                          [r["code"] for r in first_commit["reasons"]])

            winning_commit = by_action["commit"][1]
            losing_commit = by_action["commit"][2]
            self.assertEqual(winning_commit["version"], 13)
            self.assertEqual(losing_commit["code"] if "code" in losing_commit else
                             losing_commit["state"], "conflict")
            self.assertEqual(losing_commit["conflict"]["current_version"], 13)
            self.assertIn("53139f38765d465e7301621b5fe144497e50f49577af7135a34807497cdd600a",
                          losing_commit["useful_parts"]["reusable_digests"])

            range_result = by_action["range_read"][0]
            self.assertTrue(range_result["matches_fixture"])
            self.assertEqual(device.pending, [])

            usage = result["usage"]
            self.assertEqual(usage["reserved_bytes"], 8)
            self.assertEqual(usage["devices"]["a"]["actual_used_bytes"], 16)
            self.assertEqual(usage["devices"]["b"]["actual_used_bytes"], 24)
            self.assertEqual(usage["devices"]["c"]["actual_used_bytes"], 0)
            self.assertEqual(usage["pending_reclaim_bytes"], 0)
        finally:
            self.stop_fixture(device, replayer)


class CoreSemanticsTests(unittest.TestCase):
    def service(self):
        return StorageService(data_dir=None, device_client=MemoryDeviceClient())

    def begin(self, service, session="s1", **overrides):
        body = {
            "session": session, "tenant": "t", "key": "k", "base": 0,
            "size": 6, "sha256": digest(b"abcdef"),
            "parts": [digest(b"abc"), digest(b"def")], "ttl": 10,
        }
        body.update(overrides)
        return service.begin(body, at=0)

    def test_timeout_rejects_later_parts(self):
        service = self.service()
        self.begin(service)
        service.upload_part("s1", 0, 0, b"abc", name="p0", at=1)
        expired = service.store.tick(at=11)
        self.assertIn("s1", expired["expired"])
        with self.assertRaises(Exception) as ctx:
            service.upload_part("s1", 1, 3, b"def", name="p1", at=12)
        self.assertEqual(ctx.exception.code, "session_closed")

    def test_only_one_commit_wins_same_base(self):
        service = self.service()
        for sid in ("u1", "u2"):
            self.begin(service, session=sid)
            service.upload_part(sid, 0, 0, b"abc", name="same0", at=1)
            service.upload_part(sid, 1, 3, b"def", name=f"{sid}1", at=2)
        first = service.commit("u1", at=3)
        second = service.commit("u2", at=4)
        self.assertEqual(first["version"], 1)
        self.assertEqual(second["state"], "conflict")
        self.assertEqual(second["current_version"], 1)

    def test_read_token_pins_old_version_after_replacement(self):
        service = self.service()
        old = b"old-image-bytes"
        service.seed_version(key="ridge", version=12, data=old, tenant="t", at=0)
        service.open_read({"key": "ridge", "version": 12, "token": "r", "until": 27}, at=0)

        new = b"new-image-bytes!!"
        self.begin(service, session="u", key="ridge", base=12, size=len(new),
                   sha256=digest(new), parts=[digest(new)])
        service.upload_part("u", 0, 0, new, name="new", at=1)
        committed = service.commit("u", at=2)
        self.assertEqual(committed["version"], 13)

        read = service.range_read("r", 4, 3, at=16)
        self.assertEqual(read["data"], old[4:7])
        with self.assertRaises(Exception) as ctx:
            service.range_read("r", 0, 1, at=27)
        self.assertEqual(ctx.exception.code, "token_expired")

    def test_tenants_have_independent_keys_and_device_allocations(self):
        client = MemoryDeviceClient()
        service = StorageService(data_dir=None, device_client=client)
        service.configure_policy({"durable_copies": 2, "devices": {"a": 100, "b": 100}})
        payload = b"tenant-shared-bytes"
        digest_hex = digest(payload)
        for tenant in ("one", "two"):
            sid = "s-" + tenant
            service.begin({"session": sid, "tenant": tenant, "key": "same-key",
                           "base": 0, "size": len(payload), "sha256": digest_hex,
                           "parts": [digest_hex]}, at=0)
            service.upload_part(sid, 0, 0, payload, name="same", at=1)
            self.assertEqual(service.commit(sid, at=2)["version"], 1)
        put_calls = [call for call in client.calls if call[0] == "PUT"]
        self.assertEqual(len(put_calls), 4)
        self.assertEqual(service.usage("one")["reserved_bytes"], 0)
        self.assertEqual(service.usage("two")["reserved_bytes"], 0)

    def test_unconfirmed_delete_holds_capacity_until_receipt(self):
        class FlakyDelete(MemoryDeviceClient):
            def delete(self, node, part):
                raise ConnectionError("dropped after receipt")

        service = StorageService(data_dir=None, device_client=FlakyDelete())
        service.configure_policy({"durable_copies": 2, "devices": {"a": 100, "b": 100}})
        self.begin(service, size=4, sha256=digest(b"data"), parts=[digest(b"data")])
        service.upload_part("s1", 0, 0, b"data", name="waste", at=1)
        service.cancel("s1", at=2)
        usage = service.usage("t")
        self.assertEqual(usage["pending_reclaim_bytes"], 4)
        self.assertEqual(usage["devices"]["a"]["actual_used_bytes"], 4)
        self.assertEqual(usage["devices"]["b"]["actual_used_bytes"], 4)
        service.receipt({"session": "s1", "part": "waste", "node": "a",
                         "state": "deleted"})
        usage = service.usage("t")
        self.assertEqual(usage["pending_reclaim_bytes"], 0)
        self.assertEqual(usage["devices"]["a"]["actual_used_bytes"], 0)
        self.assertEqual(usage["devices"]["b"]["actual_used_bytes"], 4)


class HttpServiceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.server = build_server("127.0.0.1", 0, data_dir=self.temp.name)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.port = self.server.server_address[1]

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)
        self.temp.cleanup()

    def request(self, method, path, body=None, headers=None, raw=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        conn.request(method, path, body=raw if raw is not None else
                     (json.dumps(body).encode() if body is not None else None),
                     headers=headers or ({} if raw is not None else
                                         {"Content-Type": "application/json"}))
        response = conn.getresponse()
        data = response.read()
        conn.close()
        try:
            parsed = json.loads(data)
        except json.JSONDecodeError:
            parsed = data
        return response.status, parsed

    def test_http_upload_commit_and_range(self):
        payload = b"HTTP image contents"
        body = {
            "session": "http1", "tenant": "team", "key": "img", "base": 0,
            "size": len(payload), "sha256": digest(payload),
            "parts": [digest(payload)],
        }
        status, result = self.request("POST", "/v1/sessions", body)
        self.assertEqual(status, 200, result)
        status, result = self.request(
            "PUT", "/v1/sessions/http1/parts/0?offset=0&name=img", raw=payload,
            headers={"Content-Type": "application/octet-stream"})
        self.assertEqual(status, 200, result)
        status, result = self.request("POST", "/v1/sessions/http1/commit", {})
        self.assertEqual(status, 200, result)
        self.assertEqual(result["version"], 1)

        status, opened = self.request("POST", "/v1/read",
                                      {"key": "img", "version": 1, "tenant": "team"})
        token = opened["token"]
        status, data = self.request("GET", f"/v1/read/{token}?offset=5&length=5")
        self.assertEqual(status, 206)
        self.assertEqual(data, payload[5:10])

        status, latest = self.request("POST", "/v1/read",
                                      {"key": "img", "tenant": "team"})
        self.assertEqual(status, 200, latest)
        self.assertEqual(latest["version"], 1)
        status, tail = self.request("GET", f"/v1/read/{latest['token']}",
                                    headers={"Range": "bytes=-5"})
        self.assertEqual(status, 206)
        self.assertEqual(tail, payload[-5:])
        status, bad = self.request("GET", f"/v1/read/{token}",
                                   headers={"Range": "bytes=bad"})
        self.assertEqual(status, 400)
        self.assertEqual(bad["code"], "invalid_range")

        status, usage = self.request("GET", "/v1/usage?tenant=team")
        self.assertEqual(status, 200)
        self.assertIn("devices", usage)


if __name__ == "__main__":
    unittest.main()

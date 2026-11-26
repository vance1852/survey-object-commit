"""Command line entry point: ``python -m objectstore ...``."""

from __future__ import annotations

import argparse
import json
import sys
import threading
from pathlib import Path

from .replay import FixtureReplayer, run_fixture_scenario
from .server import build_server


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="objectstore", description=__doc__)
    sub = parser.add_subparsers(dest="command")

    serve_p = sub.add_parser("serve", help="run local object storage HTTP service")
    serve_p.add_argument("--host", default="127.0.0.1")
    serve_p.add_argument("--port", type=int, default=8080)
    serve_p.add_argument("--data-dir", default=".objectstore-data")
    serve_p.add_argument("--device-base-url", default=None,
                         help="external device/fixture base URL; defaults to local device files")
    serve_p.add_argument("--with-fixture", default=None,
                         help="optional fixtures/<name> directory to serve as device protocol")
    serve_p.add_argument("--fixture-port", type=int, default=8090)

    replay_p = sub.add_parser("replay-fixture", help="replay events.json against a running fixture")
    replay_p.add_argument("fixture_dir")
    replay_p.add_argument("--device-base-url", default="http://127.0.0.1:8090")
    replay_p.add_argument("--data-dir", default=None)
    replay_p.add_argument("--tenant", default=None)
    replay_p.add_argument("--quiet", action="store_true")

    scenario_p = sub.add_parser(
        "run-scenario", help="start the fixture itself and replay a fixtures/<case> directory")
    scenario_p.add_argument("fixture_dir")
    scenario_p.add_argument("--data-dir", default=None)
    scenario_p.add_argument("--tenant", default=None)

    if argv is None:
        argv = sys.argv[1:]
    if not argv:
        argv = ["serve"]
    args = parser.parse_args(argv)

    if args.command == "run-scenario":
        result = run_fixture_scenario(args.fixture_dir, data_dir=args.data_dir,
                                      tenant=args.tenant)
        # Bytes are not JSON; the scenario result only contains reports/metadata.
        print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
        return 0

    if args.command == "replay-fixture":
        with FixtureReplayer(args.fixture_dir, args.device_base_url,
                             data_dir=args.data_dir, tenant=args.tenant) as player:
            result = player.run()
        serializable = json.loads(json.dumps(result, ensure_ascii=False, default=str))
        print(json.dumps(serializable, ensure_ascii=False, indent=2))
        return 0

    fixture_server = None
    fixture_thread = None
    if args.with_fixture:
        # Imported from repository root when run from a checkout.
        sys.path.insert(0, str(Path.cwd()))
        from device_fixture import FixtureServer
        fixture_server = FixtureServer(("127.0.0.1", args.fixture_port), args.with_fixture)
        fixture_thread = threading.Thread(target=fixture_server.serve_forever,
                                         kwargs={"poll_interval": 0.02}, daemon=True)
        fixture_thread.start()
        if not args.device_base_url:
            args.device_base_url = f"http://127.0.0.1:{args.fixture_port}"

    httpd = build_server(args.host, args.port, data_dir=args.data_dir,
                         device_base_url=args.device_base_url)
    if args.with_fixture:
        fixture_path = Path(args.with_fixture)
        record = json.loads((fixture_path / "events.json").read_text("utf-8"))
        httpd.service.configure_policy(record.get("policy", {}))
        query_tenants = [e.get("tenant") for e in record.get("events", [])
                         if e.get("action") == "query_usage" and e.get("tenant")]
        tenant = query_tenants[0] if query_tenants else "default"
        for event in record.get("events", []):
            if event.get("action") == "open_read" and event.get("file"):
                data = (fixture_path / "objects" / event["file"]).read_bytes()
                httpd.service.seed_version(
                    key=event["key"], version=int(event["version"]), data=data,
                    tenant=tenant, at=event.get("at", 0),
                    name=Path(event["file"]).name.split(".")[0])
    print(f"objectstore listening on http://{args.host}:{args.port}", flush=True)
    if fixture_server:
        print(f"device fixture listening on http://127.0.0.1:{args.fixture_port}", flush=True)
    stop_maintenance = threading.Event()

    def maintenance_loop():
        while not stop_maintenance.wait(5.0):
            try:
                expired = httpd.service.store.tick().get("expired", [])
                for session_id in expired:
                    httpd.service.cancel(session_id, reason="timeout")
                httpd.service.recover(query_devices=False)
            except Exception:
                # Maintenance must never terminate the HTTP process.
                pass

    maintenance = threading.Thread(target=maintenance_loop, daemon=True)
    maintenance.start()
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop_maintenance.set()
        httpd.shutdown()
        httpd.server_close()
        if fixture_server:
            fixture_server.shutdown()
            fixture_server.server_close()
        if fixture_thread:
            fixture_thread.join(timeout=3)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

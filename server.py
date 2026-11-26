"""Compatibility module alias for HTTP discovery."""

from objectstore.server import ObjectStoreHandler, ObjectStoreServer, build_server, serve

app = build_server
application = build_server

__all__ = ["build_server", "serve", "ObjectStoreServer", "ObjectStoreHandler", "app", "application"]


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Run objectstore HTTP service")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--data-dir", default=".objectstore-data")
    parser.add_argument("--device-base-url", default=None)
    args = parser.parse_args()
    serve(args.host, args.port, data_dir=args.data_dir,
          device_base_url=args.device_base_url)

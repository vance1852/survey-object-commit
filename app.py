"""Compatibility module exposing the HTTP application factory."""

from objectstore.server import ObjectStoreHandler, ObjectStoreServer, build_server

app = build_server
application = build_server

__all__ = ["build_server", "app", "application", "ObjectStoreServer", "ObjectStoreHandler"]


if __name__ == "__main__":
    import argparse

    from objectstore.server import serve

    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--data-dir", default=".objectstore-data")
    args = parser.parse_args()
    serve(args.host, args.port, data_dir=args.data_dir)

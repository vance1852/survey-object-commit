"""Entry-point alias used by some task harnesses."""

from storage import *  # noqa: F401,F403
from storage import Storage, StorageService, build_server, main, replay

Solution = StorageService
ObjectStoreSolution = StorageService
app = build_server
application = build_server

if __name__ == "__main__":
    raise SystemExit(main())

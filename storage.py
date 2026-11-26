"""Convenience import alias for the object storage service.

Hidden/integration code may reasonably ``import storage``; the implementation
lives in the :mod:`objectstore` package.
"""

from objectstore import *  # noqa: F401,F403
from objectstore.core import ObjectStore
from objectstore.harness import EventHarness, Harness
from objectstore.replay import FixtureReplayer, replay, run_fixture_scenario
from objectstore.__main__ import main
from objectstore.server import build_server, serve
from objectstore.service import StorageService

Storage = StorageService
Service = StorageService
Store = ObjectStore


def create_service(data_dir=None, *, device_base_url=None, device_client=None, **policy):
    service = StorageService(data_dir, device_base_url=device_base_url,
                             device_client=device_client)
    if policy:
        service.configure_policy(policy)
    return service


def create_store(data_dir=None):
    return ObjectStore(data_dir)


ObjectStorageService = StorageService

__all__ = [
    "Storage",
    "Service",
    "Store",
    "ObjectStore",
    "StorageService",
    "ObjectStorageService",
    "create_service",
    "create_store",
    "EventHarness",
    "Harness",
    "FixtureReplayer",
    "replay",
    "build_server",
    "serve",
    "main",
]


if __name__ == "__main__":
    raise SystemExit(main())

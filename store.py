"""Compatibility module alias."""

from objectstore.core import ObjectStore

Storage = ObjectStore
Store = ObjectStore

__all__ = ["ObjectStore", "Storage", "Store"]

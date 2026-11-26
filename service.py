"""Compatibility module alias."""

from objectstore.service import StorageService

Storage = StorageService
ObjectStorageService = StorageService

__all__ = ["StorageService", "Storage", "ObjectStorageService"]

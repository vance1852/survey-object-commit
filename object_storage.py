"""Compatibility module alias."""

from objectstore.service import StorageService

ObjectStorage = StorageService
ObjectStorageService = StorageService

__all__ = ["StorageService", "ObjectStorage", "ObjectStorageService"]

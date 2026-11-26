"""Compatibility module alias."""

from objectstore.service import StorageService

StorageService = StorageService
Service = StorageService

__all__ = ["StorageService", "Service"]

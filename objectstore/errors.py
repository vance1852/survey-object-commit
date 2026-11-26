"""Errors carrying an HTTP-style status and machine-readable code."""


class StorageError(Exception):
    def __init__(self, message, *, status=400, code="invalid_request", details=None):
        super().__init__(message)
        self.message = message
        self.status = status
        self.code = code
        self.details = details or {}

    def to_dict(self):
        data = {
            "ok": False,
            "error": self.code,
            "code": self.code,
            "message": self.message,
        }
        if self.details:
            data["details"] = self.details
        return data


class ConflictError(StorageError):
    def __init__(self, message, *, code="conflict", details=None):
        super().__init__(message, status=409, code=code, details=details)


class NotFoundError(StorageError):
    def __init__(self, message, *, code="not_found", details=None):
        super().__init__(message, status=404, code=code, details=details)


class GoneError(StorageError):
    def __init__(self, message, *, code="gone", details=None):
        super().__init__(message, status=410, code=code, details=details)


class RangeNotSatisfiableError(StorageError):
    def __init__(self, message, *, code="range_not_satisfiable", details=None):
        super().__init__(message, status=416, code=code, details=details)

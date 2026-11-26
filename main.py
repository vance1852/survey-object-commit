"""Compatibility entry point."""

from storage import *  # noqa: F401,F403
from storage import main

if __name__ == "__main__":
    raise SystemExit(main())

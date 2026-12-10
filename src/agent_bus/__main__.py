"""Module entrypoint for `python3 -m agent_bus`."""

from __future__ import annotations

import sys

from agent_bus.cli import main

if __name__ == "__main__":
    raise SystemExit(main())

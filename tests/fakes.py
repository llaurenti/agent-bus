"""Deterministic clock and ID generator test doubles for agent-bus tests."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

from agent_bus.adapters.sanitizer_regex import RegexSanitizer
from agent_bus.adapters.sqlite_wal import SqliteWalStore
from agent_bus.services import BusService


class FakeClock:
    def __init__(self, initial: datetime | None = None) -> None:
        self._now = initial or datetime(2026, 12, 9, 12, 0, 0, tzinfo=timezone.utc)

    def now(self) -> datetime:
        return self._now

    def advance(self, *, seconds: int = 0, minutes: int = 0) -> datetime:
        self._now = self._now + timedelta(seconds=seconds, minutes=minutes)
        return self._now


class FakeIdGen:
    def __init__(self) -> None:
        self._counters: dict[str, int] = {}

    def new_id(self, prefix: str) -> str:
        nxt = self._counters.get(prefix, 0) + 1
        self._counters[prefix] = nxt
        return f"{prefix}_{nxt:04d}"


def make_test_service(
    db_path: Path | str = ":memory:",
    *,
    ping_pong_window: int | None = None,
    ping_pong_min_unique: int | None = None,
) -> tuple[BusService, SqliteWalStore, FakeClock, FakeIdGen]:
    store = SqliteWalStore(db_path)
    clock = FakeClock()
    id_gen = FakeIdGen()
    kwargs: dict[str, int] = {}
    if ping_pong_window is not None:
        kwargs["ping_pong_window"] = ping_pong_window
    if ping_pong_min_unique is not None:
        kwargs["ping_pong_min_unique"] = ping_pong_min_unique
    svc = BusService(
        bus=store,
        discovery=store,
        leases=store,
        sanitizer=RegexSanitizer(),
        clock=clock,
        id_gen=id_gen,
        **kwargs,
    )
    return svc, store, clock, id_gen

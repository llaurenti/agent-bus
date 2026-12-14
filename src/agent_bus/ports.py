"""Explicit Hexagonal Port protocols separating core BusService from adapters."""

from __future__ import annotations

from datetime import datetime
from typing import Protocol

from agent_bus.domain import (
    CellRegistration,
    Envelope,
    LeaseMode,
    LeaseOutcome,
    LeaseRecord,
)


class BusStorePort(Protocol):
    """Persists envelopes, atomic consumer claims, topic replay, and causal traces."""

    def append_envelope(self, envelope: Envelope) -> Envelope: ...

    def get_envelope(self, envelope_id: str) -> Envelope | None: ...

    def claim_next(
        self,
        *,
        claimant: str,
        capabilities: tuple[str, ...],
        now_iso: str,
        claim_expires_at: str,
        include_direct: bool = True,
        envelope_id: str | None = None,
    ) -> Envelope | None: ...

    def ack(
        self,
        *,
        envelope_id: str,
        claimant: str,
        now_iso: str,
    ) -> Envelope: ...

    def extend_claim(
        self,
        *,
        envelope_id: str,
        claimant: str,
        now_iso: str,
        claim_expires_at: str,
    ) -> Envelope: ...

    def nack(
        self,
        *,
        envelope_id: str,
        claimant: str,
        now_iso: str,
        reason: str = "",
        requeue: bool = True,
    ) -> Envelope: ...

    def poll_topic(
        self,
        *,
        topic_filter: str,
        after_seq: int = 0,
        limit: int = 50,
    ) -> list[Envelope]: ...

    def get_trace(self, trace_id: str) -> list[Envelope]: ...

    def list_envelopes(
        self,
        *,
        status: str | None = None,
        to: str | None = None,
        limit: int = 50,
    ) -> list[Envelope]: ...


class DiscoveryStorePort(Protocol):
    """Stores active cell registrations and capability heartbeats."""

    def upsert_cell(self, registration: CellRegistration) -> CellRegistration: ...

    def heartbeat(
        self,
        *,
        cell_id: str,
        now_iso: str,
        expires_at: str,
    ) -> CellRegistration: ...

    def deregister(self, cell_id: str) -> bool: ...

    def get_cell(self, cell_id: str) -> CellRegistration | None: ...

    def list_cells(
        self,
        *,
        capability: str | None = None,
        active_only: bool = True,
        now_iso: str,
    ) -> list[CellRegistration]: ...


class LeaseStorePort(Protocol):
    """Manages unified READ | WRITE | SLOT leases with monotonic fencing tokens."""

    def acquire(
        self,
        *,
        lease_id: str,
        resource: str,
        holder: str,
        mode: LeaseMode,
        capacity: int,
        now_iso: str,
        expires_at: str,
        enqueue_on_block: bool,
        wait_expires_at: str,
    ) -> LeaseOutcome: ...

    def renew(
        self,
        *,
        lease_id: str,
        holder: str,
        now_iso: str,
        expires_at: str,
    ) -> LeaseRecord: ...

    def release(self, *, lease_id: str, holder: str) -> bool: ...

    def check_fencing(
        self,
        *,
        resource: str,
        fencing_epoch: int,
        holder: str | None,
        now_iso: str,
    ) -> LeaseRecord: ...

    def list_leases(
        self,
        *,
        resource: str | None = None,
        active_only: bool = True,
        now_iso: str,
    ) -> list[LeaseRecord]: ...


class SanitizerPort(Protocol):
    """Redacts credentials/secrets before writing to persistent storage."""

    def scrub(self, text: str) -> str: ...


class ClockPort(Protocol):
    """Provides timezone-aware UTC time."""

    def now(self) -> datetime: ...


class IdGenPort(Protocol):
    """Generates unique prefixed identifiers."""

    def new_id(self, prefix: str) -> str: ...

"""Stdlib SQLite WAL adapter implementing BusStorePort, DiscoveryStorePort, and LeaseStorePort."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from typing import Any

from agent_bus.domain import (
    BudgetSpec,
    CellNotFoundError,
    CellRegistration,
    ClaimConflictError,
    ContextUri,
    Envelope,
    LeaseMode,
    LeaseModeConflictError,
    LeaseNotFoundError,
    LeaseOutcome,
    LeaseRecord,
    StaleFencingEpochError,
    TelemetrySpec,
)

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS envelopes (
    seq_id INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL UNIQUE,
    trace_id TEXT NOT NULL,
    parent_id TEXT,
    timestamp_utc TEXT NOT NULL,
    from_actor TEXT NOT NULL,
    to_addr TEXT NOT NULL,
    kind TEXT NOT NULL,
    ttl_hops INTEGER NOT NULL,
    payload_summary TEXT NOT NULL,
    context_uris_json TEXT NOT NULL,
    budget_json TEXT NOT NULL,
    telemetry_json TEXT NOT NULL,
    fencing_resource TEXT NOT NULL DEFAULT '',
    fencing_epoch INTEGER,
    status TEXT NOT NULL,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    claimed_by TEXT,
    claim_expires_at TEXT,
    acked_at TEXT,
    dead_letter_reason TEXT NOT NULL DEFAULT '',
    schema_version INTEGER NOT NULL DEFAULT 1
);

CREATE INDEX IF NOT EXISTS idx_envelopes_queue
    ON envelopes (status, to_addr, seq_id);

CREATE INDEX IF NOT EXISTS idx_envelopes_trace
    ON envelopes (trace_id, seq_id);

CREATE INDEX IF NOT EXISTS idx_envelopes_topic
    ON envelopes (to_addr, seq_id);

CREATE TABLE IF NOT EXISTS cells (
    cell_id TEXT PRIMARY KEY,
    node_id TEXT NOT NULL,
    driver TEXT NOT NULL,
    capabilities_json TEXT NOT NULL,
    registered_at TEXT NOT NULL,
    heartbeat_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    metadata_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_cells_expires
    ON cells (expires_at);

CREATE TABLE IF NOT EXISTS resource_epochs (
    resource TEXT PRIMARY KEY,
    current_epoch INTEGER NOT NULL DEFAULT 0,
    kind TEXT NOT NULL,
    capacity INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS leases (
    lease_id TEXT PRIMARY KEY,
    resource TEXT NOT NULL,
    holder TEXT NOT NULL,
    mode TEXT NOT NULL,
    capacity INTEGER NOT NULL,
    fencing_epoch INTEGER NOT NULL,
    acquired_at TEXT NOT NULL,
    expires_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_leases_resource
    ON leases (resource, expires_at);

CREATE TABLE IF NOT EXISTS write_waiters (
    resource TEXT NOT NULL,
    holder TEXT NOT NULL,
    queued_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    PRIMARY KEY (resource, holder)
);

CREATE INDEX IF NOT EXISTS idx_write_waiters_resource
    ON write_waiters (resource, queued_at);
"""


def _row_to_envelope(row: sqlite3.Row) -> Envelope:
    raw_uris = json.loads(row["context_uris_json"])
    uris = tuple(ContextUri(uri=u["uri"], sha256=u.get("sha256", "")) for u in raw_uris)
    raw_budget = json.loads(row["budget_json"])
    budget = BudgetSpec(
        max_cost_usd=float(raw_budget.get("max_cost_usd", 0.0)),
        max_wall_seconds=int(raw_budget.get("max_wall_seconds", 0)),
    )
    raw_tel = json.loads(row["telemetry_json"])
    telemetry = TelemetrySpec(
        driver=str(raw_tel.get("driver", "")),
        model=str(raw_tel.get("model", "")),
        tokens_in=int(raw_tel.get("tokens_in", 0)),
        tokens_out=int(raw_tel.get("tokens_out", 0)),
        cost_usd=float(raw_tel.get("cost_usd", 0.0)),
        tool_calls=tuple(str(x) for x in raw_tel.get("tool_calls", [])),
    )
    return Envelope(
        seq_id=int(row["seq_id"]),
        id=str(row["id"]),
        trace_id=str(row["trace_id"]),
        parent_id=row["parent_id"],
        timestamp_utc=str(row["timestamp_utc"]),
        from_actor=str(row["from_actor"]),
        to=str(row["to_addr"]),
        kind=row["kind"],
        ttl_hops=int(row["ttl_hops"]),
        payload_summary=str(row["payload_summary"]),
        context_uris=uris,
        budget=budget,
        telemetry=telemetry,
        fencing_resource=str(row["fencing_resource"] or ""),
        fencing_epoch=int(row["fencing_epoch"]) if row["fencing_epoch"] is not None else None,
        status=row["status"],
        attempt_count=int(row["attempt_count"]),
        max_attempts=int(row["max_attempts"]),
        claimed_by=row["claimed_by"],
        claim_expires_at=row["claim_expires_at"],
        acked_at=row["acked_at"],
        dead_letter_reason=str(row["dead_letter_reason"] or ""),
        schema_version=int(row["schema_version"]),
    )


def _row_to_cell(row: sqlite3.Row) -> CellRegistration:
    caps = tuple(str(c) for c in json.loads(row["capabilities_json"]))
    raw_meta = json.loads(row["metadata_json"])
    meta = tuple((str(k), str(v)) for k, v in raw_meta)
    return CellRegistration(
        cell_id=str(row["cell_id"]),
        node_id=str(row["node_id"]),
        driver=str(row["driver"]),
        capabilities=caps,
        registered_at=str(row["registered_at"]),
        heartbeat_at=str(row["heartbeat_at"]),
        expires_at=str(row["expires_at"]),
        metadata=meta,
    )


def _row_to_lease(row: sqlite3.Row) -> LeaseRecord:
    return LeaseRecord(
        lease_id=str(row["lease_id"]),
        resource=str(row["resource"]),
        holder=str(row["holder"]),
        mode=row["mode"],
        capacity=int(row["capacity"]),
        fencing_epoch=int(row["fencing_epoch"]),
        acquired_at=str(row["acquired_at"]),
        expires_at=str(row["expires_at"]),
    )


class SqliteWalStore:
    """Single-file SQLite WAL store implementing Bus, Discovery, and Lease ports."""

    def __init__(self, db_path: Path | str) -> None:
        self._is_memory = str(db_path) == ":memory:"
        self._path_str = ":memory:" if self._is_memory else str(Path(db_path).expanduser())
        if not self._is_memory:
            Path(self._path_str).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(
            self._path_str,
            timeout=5.0,
            isolation_level=None,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        if not self._is_memory:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
        self._conn.execute("PRAGMA busy_timeout=5000;")
        self._conn.execute("PRAGMA foreign_keys=ON;")
        self._conn.executescript(_SCHEMA_SQL)

    def close(self) -> None:
        self._conn.close()

    @contextmanager
    def _write_tx(self) -> Iterator[sqlite3.Cursor]:
        cur = self._conn.cursor()
        cur.execute("BEGIN IMMEDIATE;")
        try:
            yield cur
        except Exception:
            cur.execute("ROLLBACK;")
            raise
        else:
            cur.execute("COMMIT;")
        finally:
            cur.close()

    # ---- BusStorePort ----

    def append_envelope(self, envelope: Envelope) -> Envelope:
        uris_json = json.dumps([{"uri": u.uri, "sha256": u.sha256} for u in envelope.context_uris])
        budget_json = json.dumps(
            {
                "max_cost_usd": envelope.budget.max_cost_usd,
                "max_wall_seconds": envelope.budget.max_wall_seconds,
            }
        )
        telemetry_json = json.dumps(
            {
                "driver": envelope.telemetry.driver,
                "model": envelope.telemetry.model,
                "tokens_in": envelope.telemetry.tokens_in,
                "tokens_out": envelope.telemetry.tokens_out,
                "cost_usd": envelope.telemetry.cost_usd,
                "tool_calls": list(envelope.telemetry.tool_calls),
            }
        )
        with self._write_tx() as cur:
            cur.execute(
                """
                INSERT INTO envelopes (
                    id, trace_id, parent_id, timestamp_utc, from_actor, to_addr,
                    kind, ttl_hops, payload_summary, context_uris_json, budget_json,
                    telemetry_json, fencing_resource, fencing_epoch, status,
                    attempt_count, max_attempts, claimed_by, claim_expires_at,
                    acked_at, dead_letter_reason, schema_version
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    envelope.id,
                    envelope.trace_id,
                    envelope.parent_id,
                    envelope.timestamp_utc,
                    envelope.from_actor,
                    envelope.to,
                    envelope.kind,
                    envelope.ttl_hops,
                    envelope.payload_summary,
                    uris_json,
                    budget_json,
                    telemetry_json,
                    envelope.fencing_resource,
                    envelope.fencing_epoch,
                    envelope.status,
                    envelope.attempt_count,
                    envelope.max_attempts,
                    envelope.claimed_by,
                    envelope.claim_expires_at,
                    envelope.acked_at,
                    envelope.dead_letter_reason,
                    envelope.schema_version,
                ),
            )
            seq_id = int(cur.lastrowid)
        return replace(envelope, seq_id=seq_id)

    def get_envelope(self, envelope_id: str) -> Envelope | None:
        row = self._conn.execute(
            "SELECT * FROM envelopes WHERE id = ?", (envelope_id,)
        ).fetchone()
        return _row_to_envelope(row) if row is not None else None

    def claim_next(
        self, *, claimant: str, capabilities: tuple[str, ...], now_iso: str,
        claim_expires_at: str, include_direct: bool = True, envelope_id: str | None = None,
    ) -> Envelope | None:
        targets: list[str] = []
        if include_direct and claimant.startswith("cell:"):
            targets.append(claimant)
        for cap in capabilities:
            role_addr = f"role:{cap}"
            if role_addr not in targets:
                targets.append(role_addr)
        if not targets:
            return None

        placeholders = ", ".join("?" for _ in targets)
        with self._write_tx() as cur:
            # 1. Reclaim expired consumer leases atomically
            cur.execute(
                """
                UPDATE envelopes
                SET status = 'dead_letter',
                    claimed_by = NULL,
                    claim_expires_at = NULL,
                    dead_letter_reason = 'max_attempts_exceeded_on_timeout'
                WHERE status = 'leased'
                  AND claim_expires_at <= ?
                  AND attempt_count >= max_attempts
                """,
                (now_iso,),
            )
            cur.execute(
                """
                UPDATE envelopes
                SET status = 'ready',
                    claimed_by = NULL,
                    claim_expires_at = NULL
                WHERE status = 'leased'
                  AND claim_expires_at <= ?
                  AND attempt_count < max_attempts
                """,
                (now_iso,),
            )

            # 2. Claim oldest matching ready envelope (optionally filtered by envelope_id)
            params: list[object] = list(targets)
            id_sql = ""
            if envelope_id:
                id_sql = " AND id = ?"
                params.append(envelope_id)
            row = cur.execute(
                f"SELECT * FROM envelopes WHERE status = 'ready' AND to_addr IN ({placeholders}){id_sql} ORDER BY seq_id ASC LIMIT 1",
                tuple(params),
            ).fetchone()
            if row is None:
                return None

            new_attempts = int(row["attempt_count"]) + 1
            cur.execute(
                """
                UPDATE envelopes
                SET status = 'leased',
                    attempt_count = ?,
                    claimed_by = ?,
                    claim_expires_at = ?
                WHERE id = ?
                """,
                (new_attempts, claimant, claim_expires_at, row["id"]),
            )
            updated = cur.execute(
                "SELECT * FROM envelopes WHERE id = ?", (row["id"],)
            ).fetchone()
            return _row_to_envelope(updated)

    def ack(
        self,
        *,
        envelope_id: str,
        claimant: str,
        now_iso: str,
    ) -> Envelope:
        with self._write_tx() as cur:
            row = cur.execute(
                "SELECT * FROM envelopes WHERE id = ?", (envelope_id,)
            ).fetchone()
            if row is None:
                raise ClaimConflictError(f"Envelope {envelope_id!r} not found.")
            if row["status"] != "leased" or row["claimed_by"] != claimant:
                raise ClaimConflictError(
                    f"Envelope {envelope_id!r} is not actively leased by {claimant!r} "
                    f"(status={row['status']!r}, claimed_by={row['claimed_by']!r})."
                )
            cur.execute(
                """
                UPDATE envelopes
                SET status = 'acked',
                    acked_at = ?,
                    claim_expires_at = NULL
                WHERE id = ?
                """,
                (now_iso, envelope_id),
            )
            updated = cur.execute(
                "SELECT * FROM envelopes WHERE id = ?", (envelope_id,)
            ).fetchone()
            return _row_to_envelope(updated)

    def extend_claim(
        self,
        *,
        envelope_id: str,
        claimant: str,
        now_iso: str,
        claim_expires_at: str,
    ) -> Envelope:
        with self._write_tx() as cur:
            row = cur.execute(
                "SELECT * FROM envelopes WHERE id = ?", (envelope_id,)
            ).fetchone()
            if row is None:
                raise ClaimConflictError(f"Envelope {envelope_id!r} not found.")
            if row["status"] != "leased" or row["claimed_by"] != claimant:
                raise ClaimConflictError(
                    f"Envelope {envelope_id!r} is not actively leased by {claimant!r} "
                    f"(status={row['status']!r}, claimed_by={row['claimed_by']!r})."
                )
            current_exp = row["claim_expires_at"]
            if current_exp is None or str(current_exp) <= now_iso:
                raise ClaimConflictError(
                    f"Claim lease on {envelope_id!r} already expired at {current_exp!r}."
                )
            cur.execute(
                "UPDATE envelopes SET claim_expires_at = ? WHERE id = ?",
                (claim_expires_at, envelope_id),
            )
            updated = cur.execute(
                "SELECT * FROM envelopes WHERE id = ?", (envelope_id,)
            ).fetchone()
            return _row_to_envelope(updated)

    def nack(
        self,
        *,
        envelope_id: str,
        claimant: str,
        now_iso: str,
        reason: str = "",
        requeue: bool = True,
    ) -> Envelope:
        del now_iso
        with self._write_tx() as cur:
            row = cur.execute(
                "SELECT * FROM envelopes WHERE id = ?", (envelope_id,)
            ).fetchone()
            if row is None:
                raise ClaimConflictError(f"Envelope {envelope_id!r} not found.")
            if row["status"] != "leased" or row["claimed_by"] != claimant:
                raise ClaimConflictError(
                    f"Envelope {envelope_id!r} is not actively leased by {claimant!r} "
                    f"(status={row['status']!r}, claimed_by={row['claimed_by']!r})."
                )
            attempts = int(row["attempt_count"])
            max_attempts = int(row["max_attempts"])
            if (not requeue) or (attempts >= max_attempts):
                dlq_reason = reason or (
                    "max_attempts_exceeded_on_nack" if attempts >= max_attempts else "nack_no_requeue"
                )
                cur.execute(
                    """
                    UPDATE envelopes
                    SET status = 'dead_letter',
                        claimed_by = NULL,
                        claim_expires_at = NULL,
                        dead_letter_reason = ?
                    WHERE id = ?
                    """,
                    (dlq_reason, envelope_id),
                )
            else:
                cur.execute(
                    """
                    UPDATE envelopes
                    SET status = 'ready',
                        claimed_by = NULL,
                        claim_expires_at = NULL,
                        dead_letter_reason = ?
                    WHERE id = ?
                    """,
                    (reason, envelope_id),
                )
            updated = cur.execute(
                "SELECT * FROM envelopes WHERE id = ?", (envelope_id,)
            ).fetchone()
            return _row_to_envelope(updated)

    def poll_topic(
        self,
        *,
        topic_filter: str,
        after_seq: int = 0,
        limit: int = 50,
    ) -> list[Envelope]:
        if topic_filter.endswith("*"):
            prefix = topic_filter[:-1]
            rows = self._conn.execute(
                """
                SELECT * FROM envelopes
                WHERE status = 'topic'
                  AND seq_id > ?
                  AND to_addr LIKE ?
                ORDER BY seq_id ASC
                LIMIT ?
                """,
                (after_seq, f"{prefix}%", limit),
            ).fetchall()
        else:
            rows = self._conn.execute(
                """
                SELECT * FROM envelopes
                WHERE status = 'topic'
                  AND seq_id > ?
                  AND to_addr = ?
                ORDER BY seq_id ASC
                LIMIT ?
                """,
                (after_seq, topic_filter, limit),
            ).fetchall()
        return [_row_to_envelope(r) for r in rows]

    def get_trace(self, trace_id: str) -> list[Envelope]:
        rows = self._conn.execute(
            "SELECT * FROM envelopes WHERE trace_id = ? ORDER BY seq_id ASC",
            (trace_id,),
        ).fetchall()
        return [_row_to_envelope(r) for r in rows]

    def list_envelopes(
        self,
        *,
        status: str | None = None,
        to: str | None = None,
        limit: int = 50,
    ) -> list[Envelope]:
        clauses: list[str] = []
        params: list[Any] = []
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        if to is not None:
            clauses.append("to_addr = ?")
            params.append(to)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(limit)
        rows = self._conn.execute(
            f"SELECT * FROM envelopes {where} ORDER BY seq_id DESC LIMIT ?",
            tuple(params),
        ).fetchall()
        return [_row_to_envelope(r) for r in reversed(rows)]

    # ---- DiscoveryStorePort ----

    def upsert_cell(self, registration: CellRegistration) -> CellRegistration:
        with self._write_tx() as cur:
            cur.execute(
                """
                INSERT INTO cells (
                    cell_id, node_id, driver, capabilities_json,
                    registered_at, heartbeat_at, expires_at, metadata_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(cell_id) DO UPDATE SET
                    node_id = excluded.node_id,
                    driver = excluded.driver,
                    capabilities_json = excluded.capabilities_json,
                    heartbeat_at = excluded.heartbeat_at,
                    expires_at = excluded.expires_at,
                    metadata_json = excluded.metadata_json
                """,
                (
                    registration.cell_id,
                    registration.node_id,
                    registration.driver,
                    json.dumps(list(registration.capabilities)),
                    registration.registered_at,
                    registration.heartbeat_at,
                    registration.expires_at,
                    json.dumps([[k, v] for k, v in registration.metadata]),
                ),
            )
            row = cur.execute(
                "SELECT * FROM cells WHERE cell_id = ?", (registration.cell_id,)
            ).fetchone()
            return _row_to_cell(row)

    def heartbeat(
        self,
        *,
        cell_id: str,
        now_iso: str,
        expires_at: str,
    ) -> CellRegistration:
        with self._write_tx() as cur:
            cur.execute(
                "UPDATE cells SET heartbeat_at = ?, expires_at = ? WHERE cell_id = ?",
                (now_iso, expires_at, cell_id),
            )
            row = cur.execute(
                "SELECT * FROM cells WHERE cell_id = ?", (cell_id,)
            ).fetchone()
            if row is None:
                raise CellNotFoundError(f"Cell {cell_id!r} is not registered.")
            return _row_to_cell(row)

    def deregister(self, cell_id: str) -> bool:
        with self._write_tx() as cur:
            cur.execute("DELETE FROM cells WHERE cell_id = ?", (cell_id,))
            return cur.rowcount > 0

    def get_cell(self, cell_id: str) -> CellRegistration | None:
        row = self._conn.execute(
            "SELECT * FROM cells WHERE cell_id = ?", (cell_id,)
        ).fetchone()
        return _row_to_cell(row) if row is not None else None

    def list_cells(
        self,
        *,
        capability: str | None = None,
        active_only: bool = True,
        now_iso: str,
    ) -> list[CellRegistration]:
        if active_only:
            rows = self._conn.execute(
                "SELECT * FROM cells WHERE expires_at > ? ORDER BY cell_id ASC",
                (now_iso,),
            ).fetchall()
        else:
            rows = self._conn.execute(
                "SELECT * FROM cells ORDER BY cell_id ASC"
            ).fetchall()
        cells = [_row_to_cell(r) for r in rows]
        if capability is not None:
            cells = [c for c in cells if capability in c.capabilities]
        return cells

    # ---- LeaseStorePort ----

    @staticmethod
    def _purge_expired_leases(cur: sqlite3.Cursor, now_iso: str) -> None:
        cur.execute("DELETE FROM leases WHERE expires_at <= ?", (now_iso,))
        cur.execute("DELETE FROM write_waiters WHERE expires_at <= ?", (now_iso,))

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
    ) -> LeaseOutcome:
        req_kind = "SLOT" if mode == "SLOT" else "RW"
        with self._write_tx() as cur:
            self._purge_expired_leases(cur, now_iso)

            active_rows = cur.execute(
                "SELECT * FROM leases WHERE resource = ? ORDER BY acquired_at ASC",
                (resource,),
            ).fetchall()
            active = [_row_to_lease(r) for r in active_rows]

            epoch_row = cur.execute(
                "SELECT * FROM resource_epochs WHERE resource = ?",
                (resource,),
            ).fetchone()

            if active:
                active_modes = {l.mode for l in active}
                active_is_slot = "SLOT" in active_modes
                if (req_kind == "SLOT") != active_is_slot:
                    raise LeaseModeConflictError(
                        f"Resource {resource!r} has active {sorted(active_modes)} leases; "
                        f"cannot mix with mode {mode!r}."
                    )
                if req_kind == "SLOT" and active[0].capacity != capacity:
                    raise LeaseModeConflictError(
                        f"SLOT pool {resource!r} is active with capacity={active[0].capacity}; "
                        f"requested capacity={capacity}."
                    )

            if epoch_row is None:
                cur.execute(
                    "INSERT INTO resource_epochs (resource, current_epoch, kind, capacity) VALUES (?, 0, ?, ?)",
                    (resource, req_kind, capacity),
                )
                current_epoch = 0
            else:
                current_epoch = int(epoch_row["current_epoch"])
                if not active and (epoch_row["kind"] != req_kind or int(epoch_row["capacity"]) != capacity):
                    cur.execute(
                        "UPDATE resource_epochs SET kind = ?, capacity = ? WHERE resource = ?",
                        (req_kind, capacity, resource),
                    )

            waiter_rows = cur.execute(
                "SELECT * FROM write_waiters WHERE resource = ? ORDER BY queued_at ASC",
                (resource,),
            ).fetchall()

            # ---- SLOT mode ----
            if mode == "SLOT":
                for existing in active:
                    if existing.holder == holder:
                        cur.execute(
                            "UPDATE leases SET expires_at = ? WHERE lease_id = ?",
                            (expires_at, existing.lease_id),
                        )
                        return LeaseOutcome(
                            acquired=True,
                            lease=replace(existing, expires_at=expires_at),
                            reason="renewed_existing_slot",
                        )
                if len(active) < capacity:
                    cur.execute(
                        """
                        INSERT INTO leases (lease_id, resource, holder, mode, capacity, fencing_epoch, acquired_at, expires_at)
                        VALUES (?, ?, ?, 'SLOT', ?, ?, ?, ?)
                        """,
                        (lease_id, resource, holder, capacity, current_epoch, now_iso, expires_at),
                    )
                    rec = LeaseRecord(
                        lease_id=lease_id,
                        resource=resource,
                        holder=holder,
                        mode="SLOT",
                        capacity=capacity,
                        fencing_epoch=current_epoch,
                        acquired_at=now_iso,
                        expires_at=expires_at,
                    )
                    return LeaseOutcome(acquired=True, lease=rec, reason="acquired")
                return LeaseOutcome(
                    acquired=False,
                    lease=None,
                    reason="pool_exhausted",
                    blocking_holders=tuple(l.holder for l in active),
                )

            # ---- READ mode ----
            if mode == "READ":
                other_writers = [l for l in active if l.mode == "WRITE" and l.holder != holder]
                if other_writers:
                    return LeaseOutcome(
                        acquired=False,
                        lease=None,
                        reason="blocked_by_active_writer",
                        blocking_holders=tuple(l.holder for l in other_writers),
                    )
                for existing in active:
                    if existing.holder == holder:
                        cur.execute(
                            "UPDATE leases SET expires_at = ? WHERE lease_id = ?",
                            (expires_at, existing.lease_id),
                        )
                        return LeaseOutcome(
                            acquired=True,
                            lease=replace(existing, expires_at=expires_at),
                            reason="renewed_existing_lease",
                        )
                other_waiting_writers = [
                    str(w["holder"]) for w in waiter_rows if str(w["holder"]) != holder
                ]
                if other_waiting_writers:
                    return LeaseOutcome(
                        acquired=False,
                        lease=None,
                        reason="blocked_by_waiting_writer",
                        blocking_holders=tuple(other_waiting_writers),
                    )
                cur.execute(
                    """
                    INSERT INTO leases (lease_id, resource, holder, mode, capacity, fencing_epoch, acquired_at, expires_at)
                    VALUES (?, ?, ?, 'READ', 1, ?, ?, ?)
                    """,
                    (lease_id, resource, holder, current_epoch, now_iso, expires_at),
                )
                rec = LeaseRecord(
                    lease_id=lease_id,
                    resource=resource,
                    holder=holder,
                    mode="READ",
                    capacity=1,
                    fencing_epoch=current_epoch,
                    acquired_at=now_iso,
                    expires_at=expires_at,
                )
                return LeaseOutcome(acquired=True, lease=rec, reason="acquired")

            # ---- WRITE mode ----
            other_active = [l for l in active if l.holder != holder]
            if other_active:
                queued = False
                if enqueue_on_block:
                    cur.execute(
                        """
                        INSERT INTO write_waiters (resource, holder, queued_at, expires_at)
                        VALUES (?, ?, ?, ?)
                        ON CONFLICT(resource, holder) DO UPDATE SET
                            expires_at = excluded.expires_at
                        """,
                        (resource, holder, now_iso, wait_expires_at),
                    )
                    queued = True
                return LeaseOutcome(
                    acquired=False,
                    lease=None,
                    reason="blocked_by_active_lease",
                    blocking_holders=tuple(l.holder for l in other_active),
                    queued_write=queued,
                )

            # Check FIFO writer-preference queue if another earlier writer is waiting
            if waiter_rows and str(waiter_rows[0]["holder"]) != holder:
                earlier_waiters = [str(waiter_rows[0]["holder"])]
                queued = False
                if enqueue_on_block:
                    cur.execute(
                        """
                        INSERT INTO write_waiters (resource, holder, queued_at, expires_at)
                        VALUES (?, ?, ?, ?)
                        ON CONFLICT(resource, holder) DO UPDATE SET
                            expires_at = excluded.expires_at
                        """,
                        (resource, holder, now_iso, wait_expires_at),
                    )
                    queued = True
                return LeaseOutcome(
                    acquired=False,
                    lease=None,
                    reason="blocked_by_earlier_waiting_writer",
                    blocking_holders=tuple(earlier_waiters),
                    queued_write=queued,
                )

            # Already holding WRITE? Renew idempotently without bumping epoch
            for existing in active:
                if existing.holder == holder and existing.mode == "WRITE":
                    cur.execute(
                        "UPDATE leases SET expires_at = ? WHERE lease_id = ?",
                        (expires_at, existing.lease_id),
                    )
                    cur.execute(
                        "DELETE FROM write_waiters WHERE resource = ? AND holder = ?",
                        (resource, holder),
                    )
                    return LeaseOutcome(
                        acquired=True,
                        lease=replace(existing, expires_at=expires_at),
                        reason="renewed_existing_write",
                    )

            # Grant fresh WRITE (or upgrade sole READ -> WRITE) with monotonic Kleppmann fencing epoch
            new_epoch = current_epoch + 1
            cur.execute(
                "UPDATE resource_epochs SET current_epoch = ? WHERE resource = ?",
                (new_epoch, resource),
            )
            cur.execute(
                "DELETE FROM leases WHERE resource = ? AND holder = ?",
                (resource, holder),
            )
            cur.execute(
                "DELETE FROM write_waiters WHERE resource = ? AND holder = ?",
                (resource, holder),
            )
            cur.execute(
                """
                INSERT INTO leases (lease_id, resource, holder, mode, capacity, fencing_epoch, acquired_at, expires_at)
                VALUES (?, ?, ?, 'WRITE', 1, ?, ?, ?)
                """,
                (lease_id, resource, holder, new_epoch, now_iso, expires_at),
            )
            rec = LeaseRecord(
                lease_id=lease_id,
                resource=resource,
                holder=holder,
                mode="WRITE",
                capacity=1,
                fencing_epoch=new_epoch,
                acquired_at=now_iso,
                expires_at=expires_at,
            )
            return LeaseOutcome(acquired=True, lease=rec, reason="acquired")

    def renew(
        self,
        *,
        lease_id: str,
        holder: str,
        now_iso: str,
        expires_at: str,
    ) -> LeaseRecord:
        with self._write_tx() as cur:
            self._purge_expired_leases(cur, now_iso)
            row = cur.execute(
                "SELECT * FROM leases WHERE lease_id = ?", (lease_id,)
            ).fetchone()
            if row is None or str(row["holder"]) != holder:
                raise LeaseNotFoundError(
                    f"Active lease {lease_id!r} not found for holder {holder!r}."
                )
            cur.execute(
                "UPDATE leases SET expires_at = ? WHERE lease_id = ?",
                (expires_at, lease_id),
            )
            updated = cur.execute(
                "SELECT * FROM leases WHERE lease_id = ?", (lease_id,)
            ).fetchone()
            return _row_to_lease(updated)

    def release(self, *, lease_id: str, holder: str) -> bool:
        with self._write_tx() as cur:
            cur.execute(
                "DELETE FROM leases WHERE lease_id = ? AND holder = ?",
                (lease_id, holder),
            )
            return cur.rowcount > 0

    def check_fencing(
        self,
        *,
        resource: str,
        fencing_epoch: int,
        holder: str | None,
        now_iso: str,
    ) -> LeaseRecord:
        with self._write_tx() as cur:
            self._purge_expired_leases(cur, now_iso)
            epoch_row = cur.execute(
                "SELECT current_epoch FROM resource_epochs WHERE resource = ?",
                (resource,),
            ).fetchone()
            current_epoch = int(epoch_row["current_epoch"]) if epoch_row is not None else 0
            if current_epoch != fencing_epoch:
                raise StaleFencingEpochError(
                    f"Stale fencing epoch for {resource!r}: supplied {fencing_epoch}, current is {current_epoch}."
                )
            row = cur.execute(
                """
                SELECT * FROM leases
                WHERE resource = ? AND mode = 'WRITE' AND fencing_epoch = ?
                LIMIT 1
                """,
                (resource, fencing_epoch),
            ).fetchone()
            if row is None:
                raise StaleFencingEpochError(
                    f"No active WRITE lease on {resource!r} for fencing epoch {fencing_epoch}."
                )
            lease = _row_to_lease(row)
            if holder is not None and lease.holder != holder:
                raise StaleFencingEpochError(
                    f"Fencing epoch {fencing_epoch} on {resource!r} is owned by {lease.holder!r}, not {holder!r}."
                )
            return lease

    def list_leases(
        self,
        *,
        resource: str | None = None,
        active_only: bool = True,
        now_iso: str,
    ) -> list[LeaseRecord]:
        with self._write_tx() as cur:
            if active_only:
                self._purge_expired_leases(cur, now_iso)
            if resource is not None:
                rows = cur.execute(
                    "SELECT * FROM leases WHERE resource = ? ORDER BY acquired_at ASC",
                    (resource,),
                ).fetchall()
            else:
                rows = cur.execute(
                    "SELECT * FROM leases ORDER BY resource ASC, acquired_at ASC"
                ).fetchall()
            return [_row_to_lease(r) for r in rows]

"""Pure domain models, address parsers, typed errors, and invariants (zero I/O)."""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Literal

AddressScheme = Literal["cell", "role", "topic"]
EnvelopeKind = Literal[
    "task",
    "result",
    "event",
    "approval_req",
    "approval_ack",
    "heartbeat",
    "telemetry",
]
DeliveryStatus = Literal["ready", "leased", "acked", "dead_letter", "topic"]
LeaseMode = Literal["READ", "WRITE", "SLOT"]

VALID_ENVELOPE_KINDS: frozenset[str] = frozenset(
    {
        "task",
        "result",
        "event",
        "approval_req",
        "approval_ack",
        "heartbeat",
        "telemetry",
    }
)
VALID_DELIVERY_STATUSES: frozenset[str] = frozenset(
    {"ready", "leased", "acked", "dead_letter", "topic"}
)
VALID_LEASE_MODES: frozenset[str] = frozenset({"READ", "WRITE", "SLOT"})

MAX_PAYLOAD_SUMMARY_CHARS = 4000
MAX_TTL_HOPS = 32
DEFAULT_TTL_HOPS = 8
DEFAULT_PING_PONG_WINDOW = 6
DEFAULT_PING_PONG_MIN_UNIQUE = 3

_TOKEN_RE = re.compile(r"\A[a-z0-9][a-z0-9._-]{0,63}\Z")
_TOPIC_RE = re.compile(r"\A[a-z0-9][a-z0-9._-]{0,95}\Z")
_TOPIC_FILTER_RE = re.compile(r"\A[a-z0-9][a-z0-9._-]{0,94}(?:\*)?\Z")
_RESOURCE_RE = re.compile(r"\A[a-z0-9][a-z0-9._:/-]{0,191}\Z")
_URI_RE = re.compile(r"\A[a-z][a-z0-9+.-]*://[^\s]+\Z")
_SHA256_RE = re.compile(r"\A[0-9a-fA-F]{8,64}\Z")


def utc_now() -> datetime:
    """Return timezone-aware UTC datetime."""
    return datetime.now(timezone.utc)


def format_utc_iso(dt: datetime) -> str:
    """Format datetime as UTC RFC 3339 string ending in 'Z'."""
    aware = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    return aware.isoformat().replace("+00:00", "Z")


def parse_utc_iso(raw: str) -> datetime:
    """Parse an ISO-8601 timestamp into timezone-aware UTC datetime."""
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


class BusError(Exception):
    """Base error for all agent-bus domain failures."""


class ValidationError(BusError):
    """Raised when an input field violates a domain invariant."""


class AddressValidationError(ValidationError):
    """Raised when an actor ID or destination address is malformed."""


class PayloadTooLargeError(ValidationError):
    """Raised when payload_summary exceeds Claim-Check length cap."""


class ParentNotFoundError(BusError):
    """Raised when parent_id does not reference an existing envelope."""


class CausalIntegrityError(BusError):
    """Raised when trace_id or ttl_hops violates causal lineage rules."""


class TtlExhaustedError(BusError):
    """Raised fail-closed when hop ttl reaches 0 (envelope recorded in DLQ)."""

    def __init__(self, message: str, *, envelope: Envelope | None = None) -> None:
        super().__init__(message)
        self.envelope = envelope


class BudgetExceededError(BusError):
    """Raised fail-closed when cumulative trace spend exceeds root max_cost_usd."""

    def __init__(self, message: str, *, envelope: Envelope | None = None) -> None:
        super().__init__(message)
        self.envelope = envelope


class PingPongLoopError(BusError):
    """Raised fail-closed when a causal lineage cycles across too few destinations."""

    def __init__(self, message: str, *, envelope: Envelope | None = None) -> None:
        super().__init__(message)
        self.envelope = envelope


class ClaimConflictError(BusError):
    """Raised when ack/nack targets an envelope not leased by the caller."""


class CellNotFoundError(BusError):
    """Raised when a target cell registration cannot be found."""


class LeaseNotFoundError(BusError):
    """Raised when a lease_id does not exist or is not owned by the caller."""


class LeaseConflictError(BusError):
    """Raised when a lease cannot be acquired due to an active conflict."""


class LeaseModeConflictError(BusError):
    """Raised when SLOT and READ/WRITE modes or mismatched capacities collide."""


class StaleFencingEpochError(BusError):
    """Raised fail-closed when a write/publish supplies a stale or inactive fencing epoch."""


@dataclass(frozen=True)
class Address:
    """Parsed destination address on agent-bus."""

    scheme: AddressScheme
    target: str
    raw: str


def parse_actor_id(raw: str) -> str:
    """Validate a polymorphic actor ID (cell:<node>/<id> | human:<id> | system:<id>)."""
    if not isinstance(raw, str) or ":" not in raw:
        raise AddressValidationError(
            f"Invalid actor ID {raw!r}: expected 'cell:<node>/<id>', 'human:<id>', or 'system:<id>'."
        )
    scheme, _, rest = raw.strip().partition(":")
    if scheme == "cell":
        if "/" not in rest:
            raise AddressValidationError(
                f"Invalid cell actor ID {raw!r}: expected 'cell:<node>/<instance>'."
            )
        node, _, inst = rest.partition("/")
        if "/" in inst or not _TOKEN_RE.fullmatch(node) or not _TOKEN_RE.fullmatch(inst):
            raise AddressValidationError(
                f"Invalid cell actor ID {raw!r}: node and instance must match {_TOKEN_RE.pattern!r}."
            )
        return f"cell:{node}/{inst}"
    if scheme in {"human", "system"}:
        if not _TOKEN_RE.fullmatch(rest):
            raise AddressValidationError(
                f"Invalid {scheme} actor ID {raw!r}: identifier must match {_TOKEN_RE.pattern!r}."
            )
        return f"{scheme}:{rest}"
    raise AddressValidationError(
        f"Unsupported actor scheme {scheme!r} in {raw!r}; expected 'cell', 'human', or 'system'."
    )


def parse_destination(raw: str) -> Address:
    """Validate and parse a routing destination (cell:* | role:* | topic:*)."""
    if not isinstance(raw, str) or ":" not in raw:
        raise AddressValidationError(
            f"Invalid destination {raw!r}: expected 'cell:<node>/<id>', 'role:<cap>', or 'topic:<name>'."
        )
    scheme, _, rest = raw.strip().partition(":")
    if scheme == "cell":
        canonical = parse_actor_id(raw)
        return Address(scheme="cell", target=canonical.split(":", 1)[1], raw=canonical)
    if scheme == "role":
        if not _TOKEN_RE.fullmatch(rest):
            raise AddressValidationError(
                f"Invalid role destination {raw!r}: capability must match {_TOKEN_RE.pattern!r}."
            )
        return Address(scheme="role", target=rest, raw=f"role:{rest}")
    if scheme == "topic":
        if not _TOPIC_RE.fullmatch(rest):
            raise AddressValidationError(
                f"Invalid topic destination {raw!r}: topic must match {_TOPIC_RE.pattern!r}."
            )
        return Address(scheme="topic", target=rest, raw=f"topic:{rest}")
    raise AddressValidationError(
        f"Unsupported destination scheme {scheme!r} in {raw!r}; expected 'cell', 'role', or 'topic'."
    )


def validate_topic_filter(raw: str) -> str:
    """Validate a topic poll filter (exact 'topic:foo.bar' or wildcard 'topic:foo.*')."""
    if not isinstance(raw, str) or not raw.strip():
        raise AddressValidationError("Topic filter must be a non-empty string.")
    text = raw.strip()
    if text.startswith("topic:"):
        body = text[len("topic:") :]
    else:
        body = text
    if not _TOPIC_FILTER_RE.fullmatch(body):
        raise AddressValidationError(
            f"Invalid topic filter {raw!r}: expected 'topic:<name>' or 'topic:<prefix>*'."
        )
    return f"topic:{body}"


def validate_capability(raw: str) -> str:
    """Validate a single capability name advertised by a cell."""
    if not isinstance(raw, str) or not _TOKEN_RE.fullmatch(raw.strip()):
        raise ValidationError(
            f"Invalid capability {raw!r}: must match {_TOKEN_RE.pattern!r}."
        )
    return raw.strip()


def validate_resource(raw: str) -> str:
    """Validate a lockable resource URI (e.g. tree:billing-api, pool:local-gpu)."""
    if not isinstance(raw, str) or not _RESOURCE_RE.fullmatch(raw.strip()):
        raise ValidationError(
            f"Invalid resource identifier {raw!r}: must match {_RESOURCE_RE.pattern!r}."
        )
    return raw.strip()


@dataclass(frozen=True)
class ContextUri:
    """Claim-Check reference to durable Data Plane content (e.g. ai-memory)."""

    uri: str
    sha256: str = ""

    def validate(self) -> None:
        if not isinstance(self.uri, str) or not _URI_RE.fullmatch(self.uri.strip()):
            raise ValidationError(
                f"Invalid context URI {self.uri!r}: expected '<scheme>://<path>' with no whitespace."
            )
        if self.sha256 and not _SHA256_RE.fullmatch(self.sha256.strip()):
            raise ValidationError(f"Invalid context URI sha256 digest: {self.sha256!r}.")


@dataclass(frozen=True)
class BudgetSpec:
    """Optional budget bounds declared on an envelope."""

    max_cost_usd: float = 0.0
    max_wall_seconds: int = 0

    def validate(self) -> None:
        if isinstance(self.max_cost_usd, bool) or self.max_cost_usd < 0.0:
            raise ValidationError("budget.max_cost_usd must be >= 0.0.")
        if isinstance(self.max_wall_seconds, bool) or self.max_wall_seconds < 0:
            raise ValidationError("budget.max_wall_seconds must be >= 0.")


@dataclass(frozen=True)
class TelemetrySpec:
    """Inline audit telemetry captured on every causal edge."""

    driver: str = ""
    model: str = ""
    tokens_in: int = 0
    tokens_out: int = 0
    cost_usd: float = 0.0
    tool_calls: tuple[str, ...] = ()
    duration_ms: int = 0
    tokens_thinking: int = 0
    tokens_cache_read: int = 0
    thinking_summary: str = ""
    thinking_uri: str = ""

    def validate(self) -> None:
        for name, val in (
            ("tokens_in", self.tokens_in),
            ("tokens_out", self.tokens_out),
            ("duration_ms", self.duration_ms),
            ("tokens_thinking", self.tokens_thinking),
            ("tokens_cache_read", self.tokens_cache_read),
        ):
            if isinstance(val, bool) or val < 0:
                raise ValidationError(f"telemetry.{name} must be >= 0.")
        if isinstance(self.cost_usd, bool) or self.cost_usd < 0.0:
            raise ValidationError("telemetry.cost_usd must be >= 0.0.")
        if len(self.thinking_summary) > 500:
            raise ValidationError("telemetry.thinking_summary must be <= 500 chars.")
        if len(self.thinking_uri) > 512:
            raise ValidationError("telemetry.thinking_uri must be <= 512 chars.")

    def to_dict(self) -> dict[str, Any]:
        return {
            "driver": self.driver,
            "model": self.model,
            "tokens_in": self.tokens_in,
            "tokens_out": self.tokens_out,
            "cost_usd": self.cost_usd,
            "tool_calls": list(self.tool_calls),
            "duration_ms": self.duration_ms,
            "tokens_thinking": self.tokens_thinking,
            "tokens_cache_read": self.tokens_cache_read,
            "thinking_summary": self.thinking_summary,
            "thinking_uri": self.thinking_uri,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> TelemetrySpec:
        return cls(
            driver=str(raw.get("driver", "") or ""),
            model=str(raw.get("model", "") or ""),
            tokens_in=int(raw.get("tokens_in", 0) or 0),
            tokens_out=int(raw.get("tokens_out", 0) or 0),
            cost_usd=float(raw.get("cost_usd", 0.0) or 0.0),
            tool_calls=tuple(str(x) for x in (raw.get("tool_calls") or ())),
            duration_ms=int(raw.get("duration_ms", 0) or 0),
            tokens_thinking=int(raw.get("tokens_thinking", 0) or 0),
            tokens_cache_read=int(raw.get("tokens_cache_read", 0) or 0),
            thinking_summary=str(raw.get("thinking_summary", "") or ""),
            thinking_uri=str(raw.get("thinking_uri", "") or ""),
        )


@dataclass(frozen=True)
class Envelope:
    """Immutable causal wire packet persisted on agent-bus."""

    seq_id: int
    id: str
    trace_id: str
    parent_id: str | None
    timestamp_utc: str
    from_actor: str
    to: str
    kind: EnvelopeKind
    ttl_hops: int
    payload_summary: str
    context_uris: tuple[ContextUri, ...] = ()
    budget: BudgetSpec = BudgetSpec()
    telemetry: TelemetrySpec = TelemetrySpec()
    fencing_resource: str = ""
    fencing_epoch: int | None = None
    status: DeliveryStatus = "ready"
    attempt_count: int = 0
    max_attempts: int = 3
    claimed_by: str | None = None
    claim_expires_at: str | None = None
    acked_at: str | None = None
    dead_letter_reason: str = ""
    schema_version: int = 1


@dataclass(frozen=True)
class CellRegistration:
    """Active service-discovery entry for a Cell or Actor on a Node."""

    cell_id: str
    node_id: str
    driver: str
    capabilities: tuple[str, ...]
    registered_at: str
    heartbeat_at: str
    expires_at: str
    metadata: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class LeaseRecord:
    """Active heartbeat-backed resource lock or counted pool slot."""

    lease_id: str
    resource: str
    holder: str
    mode: LeaseMode
    capacity: int
    fencing_epoch: int
    acquired_at: str
    expires_at: str


@dataclass(frozen=True)
class LeaseOutcome:
    """Result of attempting to acquire a resource lease."""

    acquired: bool
    lease: LeaseRecord | None
    reason: str = ""
    blocking_holders: tuple[str, ...] = ()
    queued_write: bool = False


@dataclass(frozen=True)
class TraceReport:
    """Reconstructed Causal Audit DAG and spend rollup for a trace_id."""

    trace_id: str
    envelopes: tuple[Envelope, ...]
    total_tokens_in: int
    total_tokens_out: int
    total_cost_usd: float
    max_cost_usd: float
    actors: tuple[str, ...]
    dead_letters: int
    total_duration_ms: int = 0
    total_tokens_thinking: int = 0
    total_tokens_cache_read: int = 0


def validate_ping_pong_config(window: int, min_unique: int) -> None:
    """Validate causal ping-pong detection bounds (window=0 disables detection)."""
    if isinstance(window, bool) or window < 0:
        raise ValidationError("ping_pong_window must be 0 (disabled) or an integer >= 2.")
    if window == 0:
        return
    if window < 2:
        raise ValidationError("ping_pong_window must be 0 (disabled) or an integer >= 2.")
    if isinstance(min_unique, bool) or min_unique < 2 or min_unique > window:
        raise ValidationError(
            f"ping_pong_min_unique must be an integer between 2 and ping_pong_window ({window})."
        )


def detect_ping_pong(
    *,
    trace_envelopes: Sequence[Envelope],
    parent_id: str | None,
    candidate_to: str,
    window: int = DEFAULT_PING_PONG_WINDOW,
    min_unique: int = DEFAULT_PING_PONG_MIN_UNIQUE,
) -> str | None:
    """Return a dead-letter reason if appending candidate_to forms a ping-pong loop.

    Walks strictly along the causal ancestor chain (parent_id -> ... -> root) so
    parallel sibling branches in the same trace do not interfere. Topic broadcasts
    (to='topic:*') are passive pub/sub events and are excluded from handoff detection.
    """
    validate_ping_pong_config(window, min_unique)
    if window == 0 or parent_id is None or candidate_to.startswith("topic:"):
        return None

    by_id = {env.id: env for env in trace_envelopes}
    recent_destinations: list[str] = [candidate_to]
    visited: set[str] = set()
    cursor: str | None = parent_id

    while cursor is not None and len(recent_destinations) < window:
        if cursor in visited:
            break
        visited.add(cursor)
        ancestor = by_id.get(cursor)
        if ancestor is None:
            break
        if not ancestor.to.startswith("topic:"):
            recent_destinations.append(ancestor.to)
        cursor = ancestor.parent_id

    if len(recent_destinations) < window:
        return None

    unique = sorted(set(recent_destinations))
    if len(unique) < min_unique:
        return (
            f"ping_pong_loop (window={window}, unique_destinations={len(unique)}<{min_unique}, "
            f"destinations={','.join(unique)})"
        )
    return None

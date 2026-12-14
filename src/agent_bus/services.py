"""Core deterministic BusService enforcing causal physics, routing, discovery, and leases."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import timedelta

from agent_bus.domain import (
    DEFAULT_PING_PONG_MIN_UNIQUE,
    DEFAULT_PING_PONG_WINDOW,
    DEFAULT_TTL_HOPS,
    MAX_PAYLOAD_SUMMARY_CHARS,
    MAX_TTL_HOPS,
    VALID_ENVELOPE_KINDS,
    VALID_LEASE_MODES,
    BudgetExceededError,
    BudgetSpec,
    CausalIntegrityError,
    CellRegistration,
    ContextUri,
    DeliveryStatus,
    Envelope,
    EnvelopeKind,
    LeaseMode,
    LeaseOutcome,
    LeaseRecord,
    ParentNotFoundError,
    PayloadTooLargeError,
    PingPongLoopError,
    TelemetrySpec,
    TraceReport,
    TtlExhaustedError,
    ValidationError,
    detect_ping_pong,
    format_utc_iso,
    parse_actor_id,
    parse_destination,
    validate_capability,
    validate_ping_pong_config,
    validate_resource,
    validate_topic_filter,
)
from agent_bus.ports import (
    BusStorePort,
    ClockPort,
    DiscoveryStorePort,
    IdGenPort,
    LeaseStorePort,
    SanitizerPort,
)


def _dedupe_capabilities(raw_caps: Sequence[str]) -> tuple[str, ...]:
    seen: set[str] = set()
    ordered: list[str] = []
    for raw in raw_caps:
        cap = validate_capability(raw)
        if cap not in seen:
            seen.add(cap)
            ordered.append(cap)
    return tuple(ordered)


class BusService:
    """Thin application service coordinating bus routing, discovery, leases, and causal audit."""

    def __init__(
        self,
        *,
        bus: BusStorePort,
        discovery: DiscoveryStorePort,
        leases: LeaseStorePort,
        sanitizer: SanitizerPort,
        clock: ClockPort,
        id_gen: IdGenPort,
        ping_pong_window: int = DEFAULT_PING_PONG_WINDOW,
        ping_pong_min_unique: int = DEFAULT_PING_PONG_MIN_UNIQUE,
    ) -> None:
        validate_ping_pong_config(ping_pong_window, ping_pong_min_unique)
        self._bus = bus
        self._discovery = discovery
        self._leases = leases
        self._sanitizer = sanitizer
        self._clock = clock
        self._id_gen = id_gen
        self._ping_pong_window = ping_pong_window
        self._ping_pong_min_unique = ping_pong_min_unique

    # ---- Service Discovery ----

    def register_cell(
        self,
        *,
        cell_id: str,
        driver: str,
        capabilities: Sequence[str] = (),
        node_id: str | None = None,
        ttl_seconds: int = 300,
        metadata: Mapping[str, str] | None = None,
    ) -> CellRegistration:
        canonical_id = parse_actor_id(cell_id)
        if not isinstance(driver, str) or not driver.strip():
            raise ValidationError("driver must be a non-empty string.")
        if isinstance(ttl_seconds, bool) or ttl_seconds <= 0:
            raise ValidationError("ttl_seconds must be a positive integer.")

        caps = _dedupe_capabilities(capabilities)
        resolved_node = (node_id or "").strip()
        if not resolved_node:
            if canonical_id.startswith("cell:"):
                resolved_node = canonical_id.split(":", 1)[1].split("/", 1)[0]
            else:
                resolved_node = "local"

        scrubbed_meta: list[tuple[str, str]] = []
        if metadata:
            for k in sorted(metadata):
                key = str(k).strip()
                if not key:
                    continue
                scrubbed_meta.append((key, self._sanitizer.scrub(str(metadata[k]))))

        now = self._clock.now()
        now_iso = format_utc_iso(now)
        expires_iso = format_utc_iso(now + timedelta(seconds=ttl_seconds))
        existing = self._discovery.get_cell(canonical_id)
        registered_at = existing.registered_at if existing is not None else now_iso

        reg = CellRegistration(
            cell_id=canonical_id,
            node_id=resolved_node,
            driver=driver.strip(),
            capabilities=caps,
            registered_at=registered_at,
            heartbeat_at=now_iso,
            expires_at=expires_iso,
            metadata=tuple(scrubbed_meta),
        )
        return self._discovery.upsert_cell(reg)

    def heartbeat_cell(self, *, cell_id: str, ttl_seconds: int = 300) -> CellRegistration:
        canonical_id = parse_actor_id(cell_id)
        if isinstance(ttl_seconds, bool) or ttl_seconds <= 0:
            raise ValidationError("ttl_seconds must be a positive integer.")
        now = self._clock.now()
        return self._discovery.heartbeat(
            cell_id=canonical_id,
            now_iso=format_utc_iso(now),
            expires_at=format_utc_iso(now + timedelta(seconds=ttl_seconds)),
        )

    def deregister_cell(self, *, cell_id: str) -> bool:
        canonical_id = parse_actor_id(cell_id)
        return self._discovery.deregister(canonical_id)

    def discover_cells(
        self,
        *,
        capability: str | None = None,
        active_only: bool = True,
    ) -> list[CellRegistration]:
        cap = validate_capability(capability) if capability is not None else None
        now_iso = format_utc_iso(self._clock.now())
        return self._discovery.list_cells(
            capability=cap,
            active_only=active_only,
            now_iso=now_iso,
        )

    # ---- Unified READ | WRITE | SLOT Leases ----

    def acquire_lease(
        self,
        *,
        resource: str,
        holder: str,
        mode: LeaseMode = "WRITE",
        capacity: int = 1,
        ttl_seconds: int = 300,
        enqueue_on_block: bool = True,
        wait_ttl_seconds: int = 60,
    ) -> LeaseOutcome:
        res = validate_resource(resource)
        actor = parse_actor_id(holder)
        if mode not in VALID_LEASE_MODES:
            raise ValidationError(f"Invalid lease mode {mode!r}; expected one of {sorted(VALID_LEASE_MODES)}.")
        if isinstance(ttl_seconds, bool) or ttl_seconds <= 0:
            raise ValidationError("ttl_seconds must be a positive integer.")
        if isinstance(wait_ttl_seconds, bool) or wait_ttl_seconds <= 0:
            raise ValidationError("wait_ttl_seconds must be a positive integer.")
        if isinstance(capacity, bool) or capacity < 1:
            raise ValidationError("capacity must be an integer >= 1.")
        if mode in {"READ", "WRITE"} and capacity != 1:
            raise ValidationError(f"Lease mode {mode!r} requires capacity == 1.")

        now = self._clock.now()
        now_iso = format_utc_iso(now)
        expires_iso = format_utc_iso(now + timedelta(seconds=ttl_seconds))
        wait_expires_iso = format_utc_iso(now + timedelta(seconds=wait_ttl_seconds))
        lease_id = self._id_gen.new_id("lse")

        return self._leases.acquire(
            lease_id=lease_id,
            resource=res,
            holder=actor,
            mode=mode,
            capacity=capacity,
            now_iso=now_iso,
            expires_at=expires_iso,
            enqueue_on_block=enqueue_on_block,
            wait_expires_at=wait_expires_iso,
        )

    def renew_lease(
        self,
        *,
        lease_id: str,
        holder: str,
        ttl_seconds: int = 300,
    ) -> LeaseRecord:
        if not isinstance(lease_id, str) or not lease_id.strip():
            raise ValidationError("lease_id must be non-empty.")
        actor = parse_actor_id(holder)
        if isinstance(ttl_seconds, bool) or ttl_seconds <= 0:
            raise ValidationError("ttl_seconds must be a positive integer.")
        now = self._clock.now()
        return self._leases.renew(
            lease_id=lease_id.strip(),
            holder=actor,
            now_iso=format_utc_iso(now),
            expires_at=format_utc_iso(now + timedelta(seconds=ttl_seconds)),
        )

    def release_lease(self, *, lease_id: str, holder: str) -> bool:
        if not isinstance(lease_id, str) or not lease_id.strip():
            raise ValidationError("lease_id must be non-empty.")
        actor = parse_actor_id(holder)
        return self._leases.release(lease_id=lease_id.strip(), holder=actor)

    def verify_fencing(
        self,
        *,
        resource: str,
        fencing_epoch: int,
        holder: str | None = None,
    ) -> LeaseRecord:
        res = validate_resource(resource)
        actor = parse_actor_id(holder) if holder is not None else None
        if isinstance(fencing_epoch, bool) or fencing_epoch < 1:
            raise ValidationError("fencing_epoch must be a positive integer.")
        return self._leases.check_fencing(
            resource=res,
            fencing_epoch=fencing_epoch,
            holder=actor,
            now_iso=format_utc_iso(self._clock.now()),
        )

    def list_leases(
        self,
        *,
        resource: str | None = None,
        active_only: bool = True,
    ) -> list[LeaseRecord]:
        res = validate_resource(resource) if resource is not None else None
        return self._leases.list_leases(
            resource=res,
            active_only=active_only,
            now_iso=format_utc_iso(self._clock.now()),
        )

    # ---- Envelope Publishing, Delivery & Causal Audit DAG ----

    def publish(
        self,
        *,
        from_actor: str,
        to: str,
        kind: EnvelopeKind,
        payload_summary: str,
        parent_id: str | None = None,
        trace_id: str | None = None,
        ttl_hops: int | None = None,
        context_uris: Sequence[ContextUri] = (),
        budget: BudgetSpec | None = None,
        telemetry: TelemetrySpec | None = None,
        fencing_resource: str = "",
        fencing_epoch: int | None = None,
        max_attempts: int = 3,
    ) -> Envelope:
        sender = parse_actor_id(from_actor)
        dest = parse_destination(to)
        if kind not in VALID_ENVELOPE_KINDS:
            raise ValidationError(
                f"Invalid envelope kind {kind!r}; expected one of {sorted(VALID_ENVELOPE_KINDS)}."
            )
        if not isinstance(payload_summary, str):
            raise ValidationError("payload_summary must be a string.")
        if len(payload_summary) > MAX_PAYLOAD_SUMMARY_CHARS:
            raise PayloadTooLargeError(
                f"payload_summary length {len(payload_summary)} exceeds Claim-Check cap "
                f"of {MAX_PAYLOAD_SUMMARY_CHARS} chars; store full payload in ai-memory and pass context_uris."
            )
        if isinstance(max_attempts, bool) or max_attempts < 1:
            raise ValidationError("max_attempts must be an integer >= 1.")

        validated_uris: list[ContextUri] = []
        for item in context_uris:
            item.validate()
            validated_uris.append(ContextUri(uri=item.uri.strip(), sha256=item.sha256.strip()))

        resolved_budget = budget or BudgetSpec()
        resolved_budget.validate()
        raw_telemetry = telemetry or TelemetrySpec()
        raw_telemetry.validate()
        scrubbed_telemetry = TelemetrySpec(
            driver=raw_telemetry.driver.strip(),
            model=raw_telemetry.model.strip(),
            tokens_in=raw_telemetry.tokens_in,
            tokens_out=raw_telemetry.tokens_out,
            cost_usd=raw_telemetry.cost_usd,
            tool_calls=tuple(self._sanitizer.scrub(t.strip()) for t in raw_telemetry.tool_calls if t.strip()),
            duration_ms=raw_telemetry.duration_ms,
            tokens_thinking=raw_telemetry.tokens_thinking,
            tokens_cache_read=raw_telemetry.tokens_cache_read,
            thinking_summary=self._sanitizer.scrub(raw_telemetry.thinking_summary.strip())[:500],
            thinking_uri=raw_telemetry.thinking_uri.strip(),
        )

        now_iso = format_utc_iso(self._clock.now())

        # Fail-closed Kleppmann fencing check before writing anything
        norm_fence_res = ""
        if fencing_resource or fencing_epoch is not None:
            if not fencing_resource or fencing_epoch is None:
                raise ValidationError(
                    "Both fencing_resource and fencing_epoch must be supplied together."
                )
            norm_fence_res = validate_resource(fencing_resource)
            if isinstance(fencing_epoch, bool) or fencing_epoch < 1:
                raise ValidationError("fencing_epoch must be a positive integer.")
            self._leases.check_fencing(
                resource=norm_fence_res,
                fencing_epoch=fencing_epoch,
                holder=sender,
                now_iso=now_iso,
            )

        scrubbed_summary = self._sanitizer.scrub(payload_summary)

        # Causal lineage & TTL hop physics
        resolved_parent: str | None = parent_id.strip() if parent_id else None
        if resolved_parent is None:
            resolved_trace = trace_id.strip() if (trace_id and trace_id.strip()) else self._id_gen.new_id("trc")
            effective_ttl = DEFAULT_TTL_HOPS if ttl_hops is None else ttl_hops
            if isinstance(effective_ttl, bool) or effective_ttl < 0 or effective_ttl > MAX_TTL_HOPS:
                raise ValidationError(f"ttl_hops must be between 0 and {MAX_TTL_HOPS}.")
        else:
            parent = self._bus.get_envelope(resolved_parent)
            if parent is None:
                raise ParentNotFoundError(f"Parent envelope {resolved_parent!r} not found.")
            if trace_id and trace_id.strip() and trace_id.strip() != parent.trace_id:
                raise CausalIntegrityError(
                    f"Child trace_id {trace_id!r} conflicts with parent trace_id {parent.trace_id!r}."
                )
            resolved_trace = parent.trace_id
            max_child_ttl = max(0, parent.ttl_hops - 1)
            if ttl_hops is None:
                effective_ttl = max_child_ttl
            else:
                if isinstance(ttl_hops, bool) or ttl_hops < 0:
                    raise ValidationError("ttl_hops must be a non-negative integer.")
                if ttl_hops > max_child_ttl:
                    raise CausalIntegrityError(
                        f"Child ttl_hops ({ttl_hops}) cannot exceed parent.ttl_hops - 1 ({max_child_ttl})."
                    )
                effective_ttl = ttl_hops

        env_id = self._id_gen.new_id("env")

        def _make_env(ttl: int, status: DeliveryStatus, dlq_reason: str = "") -> Envelope:
            return Envelope(
                seq_id=0,
                id=env_id,
                trace_id=resolved_trace,
                parent_id=resolved_parent,
                timestamp_utc=now_iso,
                from_actor=sender,
                to=dest.raw,
                kind=kind,
                ttl_hops=ttl,
                payload_summary=scrubbed_summary,
                context_uris=tuple(validated_uris),
                budget=resolved_budget,
                telemetry=scrubbed_telemetry,
                fencing_resource=norm_fence_res,
                fencing_epoch=fencing_epoch,
                status=status,
                attempt_count=0,
                max_attempts=max_attempts,
                dead_letter_reason=dlq_reason,
            )

        if effective_ttl <= 0:
            saved_dead = self._bus.append_envelope(_make_env(0, "dead_letter", "ttl_exhausted"))
            raise TtlExhaustedError(
                f"Envelope {saved_dead.id} dead-lettered: ttl_hops exhausted on trace {resolved_trace}.",
                envelope=saved_dead,
            )

        # Trace-level budget conservation & causal ping-pong loop checks
        existing_trace = self._bus.get_trace(resolved_trace)
        root_budget_usd = 0.0
        if existing_trace:
            roots = [e for e in existing_trace if e.parent_id is None]
            root_env = roots[0] if roots else existing_trace[0]
            root_budget_usd = root_env.budget.max_cost_usd
        else:
            root_budget_usd = resolved_budget.max_cost_usd

        if root_budget_usd > 0.0:
            cumulative_cost = sum(e.telemetry.cost_usd for e in existing_trace) + scrubbed_telemetry.cost_usd
            if cumulative_cost > root_budget_usd + 1e-9:
                reason = f"trace_budget_exceeded ({cumulative_cost:.6f} > {root_budget_usd:.6f})"
                saved_dead = self._bus.append_envelope(_make_env(effective_ttl, "dead_letter", reason))
                raise BudgetExceededError(
                    f"Envelope {saved_dead.id} dead-lettered: {reason}.",
                    envelope=saved_dead,
                )

        ping_pong_reason = detect_ping_pong(
            trace_envelopes=existing_trace,
            parent_id=resolved_parent,
            candidate_to=dest.raw,
            window=self._ping_pong_window,
            min_unique=self._ping_pong_min_unique,
        )
        if ping_pong_reason is not None:
            saved_dead = self._bus.append_envelope(_make_env(effective_ttl, "dead_letter", ping_pong_reason))
            raise PingPongLoopError(
                f"Envelope {saved_dead.id} dead-lettered: {ping_pong_reason}.",
                envelope=saved_dead,
            )

        initial_status: DeliveryStatus = "topic" if dest.scheme == "topic" else "ready"
        return self._bus.append_envelope(_make_env(effective_ttl, initial_status))

    def claim(
        self,
        *,
        claimant: str,
        capabilities: Sequence[str] | None = None,
        lease_seconds: int = 300,
        include_direct: bool = True,
        envelope_id: str | None = None,
    ) -> Envelope | None:
        actor = parse_actor_id(claimant)
        if isinstance(lease_seconds, bool) or lease_seconds <= 0:
            raise ValidationError("lease_seconds must be a positive integer.")
        target_id = envelope_id.strip() if isinstance(envelope_id, str) and envelope_id.strip() else None

        now = self._clock.now()
        now_iso = format_utc_iso(now)
        resolved_caps: tuple[str, ...]
        if capabilities:
            resolved_caps = _dedupe_capabilities(capabilities)
        else:
            reg = self._discovery.get_cell(actor)
            if reg is not None and reg.expires_at > now_iso:
                resolved_caps = reg.capabilities
                self._discovery.heartbeat(
                    cell_id=actor,
                    now_iso=now_iso,
                    expires_at=format_utc_iso(now + timedelta(seconds=max(lease_seconds, 300))),
                )
            else:
                resolved_caps = ()

        return self._bus.claim_next(
            claimant=actor,
            capabilities=resolved_caps,
            now_iso=now_iso,
            claim_expires_at=format_utc_iso(now + timedelta(seconds=lease_seconds)),
            include_direct=include_direct,
            envelope_id=target_id,
        )

    def ack(self, *, envelope_id: str, claimant: str) -> Envelope:
        if not isinstance(envelope_id, str) or not envelope_id.strip():
            raise ValidationError("envelope_id must be non-empty.")
        actor = parse_actor_id(claimant)
        return self._bus.ack(
            envelope_id=envelope_id.strip(),
            claimant=actor,
            now_iso=format_utc_iso(self._clock.now()),
        )

    def extend_claim(
        self,
        *,
        envelope_id: str,
        claimant: str,
        lease_seconds: int = 300,
    ) -> Envelope:
        if not isinstance(envelope_id, str) or not envelope_id.strip():
            raise ValidationError("envelope_id must be non-empty.")
        actor = parse_actor_id(claimant)
        if isinstance(lease_seconds, bool) or lease_seconds <= 0:
            raise ValidationError("lease_seconds must be a positive integer.")
        now = self._clock.now()
        now_iso = format_utc_iso(now)
        new_exp = format_utc_iso(now + timedelta(seconds=lease_seconds))
        updated = self._bus.extend_claim(
            envelope_id=envelope_id.strip(),
            claimant=actor,
            now_iso=now_iso,
            claim_expires_at=new_exp,
        )
        reg = self._discovery.get_cell(actor)
        if reg is not None and reg.expires_at > now_iso:
            self._discovery.heartbeat(
                cell_id=actor,
                now_iso=now_iso,
                expires_at=format_utc_iso(now + timedelta(seconds=max(lease_seconds, 300))),
            )
        return updated

    def nack(
        self,
        *,
        envelope_id: str,
        claimant: str,
        requeue: bool = True,
        reason: str = "",
    ) -> Envelope:
        if not isinstance(envelope_id, str) or not envelope_id.strip():
            raise ValidationError("envelope_id must be non-empty.")
        actor = parse_actor_id(claimant)
        scrubbed_reason = self._sanitizer.scrub(reason.strip())
        return self._bus.nack(
            envelope_id=envelope_id.strip(),
            claimant=actor,
            now_iso=format_utc_iso(self._clock.now()),
            reason=scrubbed_reason,
            requeue=requeue,
        )

    def poll_topic(
        self,
        *,
        topic: str,
        after_seq: int = 0,
        limit: int = 50,
    ) -> list[Envelope]:
        topic_filter = validate_topic_filter(topic)
        if isinstance(after_seq, bool) or after_seq < 0:
            raise ValidationError("after_seq must be >= 0.")
        if isinstance(limit, bool) or limit <= 0:
            raise ValidationError("limit must be > 0.")
        return self._bus.poll_topic(
            topic_filter=topic_filter,
            after_seq=after_seq,
            limit=limit,
        )

    def list_envelopes(
        self,
        *,
        status: str | None = None,
        to: str | None = None,
        limit: int = 50,
    ) -> list[Envelope]:
        dest = parse_destination(to).raw if to is not None else None
        if isinstance(limit, bool) or limit <= 0:
            raise ValidationError("limit must be > 0.")
        return self._bus.list_envelopes(status=status, to=dest, limit=limit)

    def inspect_trace(self, trace_id: str) -> TraceReport:
        if not isinstance(trace_id, str) or not trace_id.strip():
            raise ValidationError("trace_id must be non-empty.")
        envelopes = self._bus.get_trace(trace_id.strip())
        total_in = sum(e.telemetry.tokens_in for e in envelopes)
        total_out = sum(e.telemetry.tokens_out for e in envelopes)
        total_cost = round(sum(e.telemetry.cost_usd for e in envelopes), 6)
        roots = [e for e in envelopes if e.parent_id is None]
        max_cost = roots[0].budget.max_cost_usd if roots else (envelopes[0].budget.max_cost_usd if envelopes else 0.0)
        actors_seen: list[str] = []
        for e in envelopes:
            if e.from_actor not in actors_seen:
                actors_seen.append(e.from_actor)
        dead_letters = sum(1 for e in envelopes if e.status == "dead_letter")
        return TraceReport(
            trace_id=trace_id.strip(),
            envelopes=tuple(envelopes),
            total_tokens_in=total_in,
            total_tokens_out=total_out,
            total_cost_usd=total_cost,
            max_cost_usd=max_cost,
            actors=tuple(actors_seen),
            dead_letters=dead_letters,
            total_duration_ms=sum(e.telemetry.duration_ms for e in envelopes),
            total_tokens_thinking=sum(e.telemetry.tokens_thinking for e in envelopes),
            total_tokens_cache_read=sum(e.telemetry.tokens_cache_read for e in envelopes),
        )

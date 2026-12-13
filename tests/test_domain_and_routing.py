"""TDD tests for C1-C5: addressing, Claim-Check/scrubbing, routing, causal physics, and DLQ."""

from __future__ import annotations

import unittest

from agent_bus.domain import (
    MAX_PAYLOAD_SUMMARY_CHARS,
    AddressValidationError,
    BudgetExceededError,
    BudgetSpec,
    CausalIntegrityError,
    ClaimConflictError,
    ContextUri,
    ParentNotFoundError,
    PayloadTooLargeError,
    PingPongLoopError,
    TelemetrySpec,
    TtlExhaustedError,
    ValidationError,
    parse_actor_id,
    parse_destination,
    validate_ping_pong_config,
)
from fakes import make_test_service


class DomainAndRoutingTests(unittest.TestCase):
    def setUp(self) -> None:
        self.svc, self.store, self.clock, self.id_gen = make_test_service()

    def tearDown(self) -> None:
        self.store.close()

    # C1: Address validation
    def test_c1_address_validation_accepts_valid_and_rejects_malformed(self) -> None:
        self.assertEqual(parse_actor_id("cell:workstation/cursor-01"), "cell:workstation/cursor-01")
        self.assertEqual(parse_actor_id("human:operator"), "human:operator")
        self.assertEqual(parse_actor_id("system:ci-runner"), "system:ci-runner")

        self.assertEqual(parse_destination("cell:vps/agy-1").scheme, "cell")
        self.assertEqual(parse_destination("role:executor.typescript").scheme, "role")
        self.assertEqual(parse_destination("topic:repo.tests.failed").scheme, "topic")

        for bad_actor in ("agent:foo", "cell:missing-slash", "cell:a/b/c", "human:Bad Upper", ""):
            with self.assertRaises(AddressValidationError):
                parse_actor_id(bad_actor)

        for bad_dest in ("queue:foo", "role:", "topic:bad space", "cell:onlynode"):
            with self.assertRaises(AddressValidationError):
                parse_destination(bad_dest)

    # C2: Claim-Check cap & secret scrubbing
    def test_c2_claim_check_cap_and_secret_scrubbing(self) -> None:
        with self.assertRaises(PayloadTooLargeError):
            self.svc.publish(
                from_actor="cell:ws/planner",
                to="role:executor",
                kind="task",
                payload_summary="x" * (MAX_PAYLOAD_SUMMARY_CHARS + 1),
            )

        with self.assertRaises(ValidationError):
            self.svc.publish(
                from_actor="cell:ws/planner",
                to="role:executor",
                kind="task",
                payload_summary="bad uri",
                context_uris=[ContextUri(uri="not-a-uri")],
            )

        secret_key = "sk-ant-1234567890abcdefghijklmnop"
        env = self.svc.publish(
            from_actor="cell:ws/planner",
            to="role:executor",
            kind="task",
            payload_summary=f"Do not leak {secret_key} or AKIAIOSFODNN7EXAMPLE",
            context_uris=[ContextUri(uri="memory://notes/spec-1", sha256="abcdef12")],
            telemetry=TelemetrySpec(tool_calls=(f"curl -H 'Bearer {secret_key}'",)),
        )
        self.assertNotIn(secret_key, env.payload_summary)
        self.assertNotIn("AKIAIOSFODNN7EXAMPLE", env.payload_summary)
        self.assertIn("[REDACTED:API_KEY]", env.payload_summary)
        self.assertIn("[REDACTED:AWS_KEY]", env.payload_summary)
        self.assertNotIn(secret_key, env.telemetry.tool_calls[0])

    # C3: Unicast, Role-Anycast competing consumers, and Topic Pub/Sub replay
    def test_c3_unicast_anycast_and_topic_cursor_replay(self) -> None:
        self.svc.register_cell(cell_id="cell:ws/exec-a", driver="agy", capabilities=["executor.ts"])
        self.svc.register_cell(cell_id="cell:ws/exec-b", driver="cursor", capabilities=["executor.ts"])

        # Unicast to exec-b only
        direct = self.svc.publish(
            from_actor="cell:ws/planner",
            to="cell:ws/exec-b",
            kind="task",
            payload_summary="Direct to B",
        )
        # Role-Anycast to any executor.ts
        anycast = self.svc.publish(
            from_actor="cell:ws/planner",
            to="role:executor.ts",
            kind="task",
            payload_summary="Any TS executor",
        )
        # Topic broadcast (not destructively claimed)
        t1 = self.svc.publish(
            from_actor="system:ci",
            to="topic:repo.tests.failed",
            kind="event",
            payload_summary="Unit test failure on branch main",
        )
        t2 = self.svc.publish(
            from_actor="system:ci",
            to="topic:repo.build.ok",
            kind="event",
            payload_summary="Build green",
        )

        # exec-a should NOT get exec-b's unicast; it gets the role anycast
        claimed_a = self.svc.claim(claimant="cell:ws/exec-a")
        self.assertIsNotNone(claimed_a)
        assert claimed_a is not None
        self.assertEqual(claimed_a.id, anycast.id)

        # exec-b gets its unicast; role anycast is already leased by exec-a
        claimed_b = self.svc.claim(claimant="cell:ws/exec-b")
        self.assertIsNotNone(claimed_b)
        assert claimed_b is not None
        self.assertEqual(claimed_b.id, direct.id)

        # Queue is now empty for both
        self.assertIsNone(self.svc.claim(claimant="cell:ws/exec-a"))
        self.assertIsNone(self.svc.claim(claimant="cell:ws/exec-b"))

        # Multi-subscriber topic replay with wildcard and cursor
        all_repo = self.svc.poll_topic(topic="topic:repo.*", after_seq=0)
        self.assertEqual([e.id for e in all_repo], [t1.id, t2.id])
        after_first = self.svc.poll_topic(topic="topic:repo.*", after_seq=t1.seq_id)
        self.assertEqual([e.id for e in after_first], [t2.id])

    # C4: Causal lineage, ttl_hops physics & budget conservation DLQ
    def test_c4_causal_ttl_and_trace_budget_physics(self) -> None:
        with self.assertRaises(ParentNotFoundError):
            self.svc.publish(
                from_actor="cell:ws/a",
                to="role:b",
                kind="task",
                payload_summary="orphan",
                parent_id="env_missing",
            )

        root = self.svc.publish(
            from_actor="cell:ws/planner",
            to="role:executor",
            kind="task",
            payload_summary="root",
            ttl_hops=2,
            budget=BudgetSpec(max_cost_usd=0.05),
            telemetry=TelemetrySpec(tokens_in=500, tokens_out=100, cost_usd=0.01),
        )

        # Cannot inflate ttl_hops above parent.ttl_hops - 1
        with self.assertRaises(CausalIntegrityError):
            self.svc.publish(
                from_actor="cell:ws/exec",
                to="role:verifier",
                kind="result",
                payload_summary="try inflate",
                parent_id=root.id,
                ttl_hops=2,
            )

        # Valid child auto-inherits trace_id and decrements ttl_hops to 1
        child = self.svc.publish(
            from_actor="cell:ws/exec",
            to="role:verifier",
            kind="result",
            payload_summary="hop 1",
            parent_id=root.id,
            telemetry=TelemetrySpec(tokens_in=800, tokens_out=200, cost_usd=0.02),
        )
        self.assertEqual(child.trace_id, root.trace_id)
        self.assertEqual(child.ttl_hops, 1)

        # Grandchild hits ttl_hops == 0 -> dead-lettered + raises TtlExhaustedError
        with self.assertRaises(TtlExhaustedError) as ttl_ctx:
            self.svc.publish(
                from_actor="cell:ws/verifier",
                to="role:executor",
                kind="task",
                payload_summary="infinite loop step",
                parent_id=child.id,
            )
        assert ttl_ctx.exception.envelope is not None
        self.assertEqual(ttl_ctx.exception.envelope.status, "dead_letter")
        self.assertEqual(ttl_ctx.exception.envelope.dead_letter_reason, "ttl_exhausted")

        # Sibling child exceeding root max_cost_usd (0.01 + 0.02 + 0.03 = 0.06 > 0.05) -> DLQ + BudgetExceededError
        with self.assertRaises(BudgetExceededError) as bud_ctx:
            self.svc.publish(
                from_actor="cell:ws/exec",
                to="role:human.approver",
                kind="approval_req",
                payload_summary="too expensive",
                parent_id=root.id,
                telemetry=TelemetrySpec(cost_usd=0.03),
            )
        assert bud_ctx.exception.envelope is not None
        self.assertEqual(bud_ctx.exception.envelope.status, "dead_letter")
        self.assertIn("trace_budget_exceeded", bud_ctx.exception.envelope.dead_letter_reason)

        report = self.svc.inspect_trace(root.trace_id)
        self.assertEqual(report.dead_letters, 2)
        self.assertEqual(len(report.envelopes), 4)

    # C5: At-least-once timeout reclaim, nack, DLQ, and wrong-claimant rejection
    def test_c5_at_least_once_reclaim_nack_dlq_and_ownership(self) -> None:
        env = self.svc.publish(
            from_actor="cell:ws/planner",
            to="role:worker",
            kind="task",
            payload_summary="flaky job",
            max_attempts=2,
        )

        # Attempt 1 claimed by worker-1
        c1 = self.svc.claim(claimant="cell:ws/worker-1", capabilities=["worker"], lease_seconds=60)
        assert c1 is not None
        self.assertEqual(c1.attempt_count, 1)

        # Wrong claimant cannot ack or nack
        with self.assertRaises(ClaimConflictError):
            self.svc.ack(envelope_id=env.id, claimant="cell:ws/worker-2")
        with self.assertRaises(ClaimConflictError):
            self.svc.nack(envelope_id=env.id, claimant="cell:ws/worker-2")

        # Advance clock past lease expiry -> worker-2 reclaims (Attempt 2)
        self.clock.advance(seconds=61)
        c2 = self.svc.claim(claimant="cell:ws/worker-2", capabilities=["worker"], lease_seconds=60)
        assert c2 is not None
        self.assertEqual(c2.id, env.id)
        self.assertEqual(c2.attempt_count, 2)
        self.assertEqual(c2.claimed_by, "cell:ws/worker-2")

        # Nack on attempt 2 == max_attempts -> permanently dead_letter
        dlq = self.svc.nack(
            envelope_id=env.id,
            claimant="cell:ws/worker-2",
            requeue=True,
            reason="transient crash",
        )
        self.assertEqual(dlq.status, "dead_letter")
        self.assertEqual(dlq.dead_letter_reason, "transient crash")
        self.assertIsNone(self.svc.claim(claimant="cell:ws/worker-1", capabilities=["worker"]))

    # M1: extend_claim renews active claim + discovery heartbeat and rejects expired/wrong claimant
    def test_m1_extend_claim_renews_active_and_rejects_expired_or_wrong_actor(self) -> None:
        reg0 = self.svc.register_cell(
            cell_id="cell:ws/worker-1",
            driver="agy",
            capabilities=["worker"],
            ttl_seconds=120,
        )
        env = self.svc.publish(
            from_actor="cell:ws/planner",
            to="role:worker",
            kind="task",
            payload_summary="long-running build",
        )
        claimed = self.svc.claim(claimant="cell:ws/worker-1", lease_seconds=60)
        assert claimed is not None
        first_exp = claimed.claim_expires_at

        # Wrong actor cannot extend
        with self.assertRaises(ClaimConflictError):
            self.svc.extend_claim(envelope_id=env.id, claimant="cell:ws/worker-2", lease_seconds=60)

        # Active owner extends before expiry -> claim & discovery heartbeat both advance
        self.clock.advance(seconds=30)
        extended = self.svc.extend_claim(envelope_id=env.id, claimant="cell:ws/worker-1", lease_seconds=120)
        self.assertGreater(extended.claim_expires_at or "", first_exp or "")
        reg1 = self.store.get_cell("cell:ws/worker-1")
        assert reg1 is not None
        self.assertGreater(reg1.expires_at, reg0.expires_at)

        # Once expired, extend_claim MUST fail closed (never resurrect expired claim)
        self.clock.advance(seconds=121)
        with self.assertRaises(ClaimConflictError):
            self.svc.extend_claim(envelope_id=env.id, claimant="cell:ws/worker-1", lease_seconds=120)

    # P1: Causal ping-pong detection dead-letters 2-role bounce (even across competing instances) before TTL runs out
    def test_p1_causal_ping_pong_dead_letters_before_ttl_exhaustion(self) -> None:
        e0 = self.svc.publish(
            from_actor="cell:ws/watchdog",
            to="role:executor",
            kind="task",
            payload_summary="fix lint",
        )
        e1 = self.svc.publish(
            from_actor="cell:ws/exec-1",
            to="role:verifier",
            kind="task",
            payload_summary="verify attempt 1",
            parent_id=e0.id,
        )
        e2 = self.svc.publish(
            from_actor="cell:ws/ver-1",
            to="role:executor",
            kind="task",
            payload_summary="failed check 1",
            parent_id=e1.id,
        )
        e3 = self.svc.publish(
            from_actor="cell:ws/exec-2",  # different competing instance on same role
            to="role:verifier",
            kind="task",
            payload_summary="verify attempt 2",
            parent_id=e2.id,
        )
        e4 = self.svc.publish(
            from_actor="cell:ws/ver-2",
            to="role:executor",
            kind="task",
            payload_summary="failed check 2",
            parent_id=e3.id,
        )
        # 5 hops so far, ttl_hops is still 4; hop 6 back to role:verifier forms window=6 with only 2 unique destinations
        self.assertGreater(e4.ttl_hops, 1)
        with self.assertRaises(PingPongLoopError) as pp_ctx:
            self.svc.publish(
                from_actor="cell:ws/exec-3",
                to="role:verifier",
                kind="task",
                payload_summary="verify attempt 3",
                parent_id=e4.id,
            )
        dead = pp_ctx.exception.envelope
        assert dead is not None
        self.assertEqual(dead.status, "dead_letter")
        self.assertEqual(dead.ttl_hops, e4.ttl_hops - 1)
        self.assertIn("ping_pong_loop", dead.dead_letter_reason)
        self.assertIn("role:executor,role:verifier", dead.dead_letter_reason)

        # Terminal DLQ envelope is recorded in trace and cannot be claimed
        report = self.svc.inspect_trace(e0.trace_id)
        self.assertEqual(report.dead_letters, 1)
        self.assertEqual(len(report.envelopes), 6)
        # Drain ready envelopes; dead-lettered hop 6 must never be delivered
        claimed_ids: list[str] = []
        while True:
            got = self.svc.claim(claimant="cell:ws/ver-1", capabilities=["verifier"])
            if got is None:
                break
            claimed_ids.append(got.id)
        self.assertNotIn(dead.id, claimed_ids)

    # P2: Escalating to a 3rd destination (e.g. human.approver) or emitting a topic broadcast breaks/bypasses ping-pong
    def test_p2_escalation_and_topic_broadcast_do_not_false_positive(self) -> None:
        e0 = self.svc.publish(from_actor="cell:ws/watchdog", to="role:executor", kind="task", payload_summary="s0")
        e1 = self.svc.publish(from_actor="cell:ws/exec", to="role:verifier", kind="task", payload_summary="s1", parent_id=e0.id)
        e2 = self.svc.publish(from_actor="cell:ws/ver", to="role:executor", kind="task", payload_summary="s2", parent_id=e1.id)
        e3 = self.svc.publish(from_actor="cell:ws/exec", to="role:verifier", kind="task", payload_summary="s3", parent_id=e2.id)
        e4 = self.svc.publish(from_actor="cell:ws/ver", to="role:executor", kind="task", payload_summary="s4", parent_id=e3.id)

        # Topic observability event on hop 6 is exempt from handoff loop detection
        topic_ev = self.svc.publish(
            from_actor="cell:ws/exec",
            to="topic:mesh.verify",
            kind="event",
            payload_summary="telemetry note",
            parent_id=e4.id,
        )
        self.assertEqual(topic_ev.status, "topic")

        # Escalating to role:human.approver introduces a 3rd unique destination -> allowed
        escalated = self.svc.publish(
            from_actor="cell:ws/exec",
            to="role:human.approver",
            kind="approval_req",
            payload_summary="need human decision",
            parent_id=e4.id,
        )
        self.assertEqual(escalated.status, "ready")

    # P3: Parallel sibling fan-out under one trace_id must not trigger ping-pong; self-loop must
    def test_p3_sibling_fanout_allowed_and_self_loop_blocked(self) -> None:
        root = self.svc.publish(
            from_actor="cell:ws/planner",
            to="role:planner",
            kind="task",
            payload_summary="root plan",
        )
        # 8 parallel children all targeting role:executor under same trace_id -> not a loop
        for i in range(8):
            child = self.svc.publish(
                from_actor="cell:ws/planner",
                to="role:executor",
                kind="task",
                payload_summary=f"subtask {i}",
                parent_id=root.id,
            )
            self.assertEqual(child.status, "ready")

        # Self-loop along a single ancestor chain (cell:ws/a -> cell:ws/a x6) -> blocked
        cur = self.svc.publish(from_actor="cell:ws/a", to="cell:ws/a", kind="task", payload_summary="self 0")
        for i in range(1, 5):
            cur = self.svc.publish(
                from_actor="cell:ws/a",
                to="cell:ws/a",
                kind="task",
                payload_summary=f"self {i}",
                parent_id=cur.id,
            )
        with self.assertRaises(PingPongLoopError):
            self.svc.publish(
                from_actor="cell:ws/a",
                to="cell:ws/a",
                kind="task",
                payload_summary="self 5",
                parent_id=cur.id,
            )

    # P4: Ping-pong config validation, custom tighter window, and explicit disable (window=0)
    def test_p4_ping_pong_config_validation_and_overrides(self) -> None:
        for bad_w, bad_m in [(-1, 2), (1, 2), (4, 1), (4, 5), (True, 2), (4, False)]:
            with self.assertRaises(ValidationError):
                validate_ping_pong_config(bad_w, bad_m)

        # Tighter window=4, min_unique=3 stops on hop 4
        tight_svc, tight_store, _, _ = make_test_service(ping_pong_window=4, ping_pong_min_unique=3)
        try:
            a0 = tight_svc.publish(from_actor="cell:ws/w", to="role:a", kind="task", payload_summary="0")
            a1 = tight_svc.publish(from_actor="cell:ws/a", to="role:b", kind="task", payload_summary="1", parent_id=a0.id)
            a2 = tight_svc.publish(from_actor="cell:ws/b", to="role:a", kind="task", payload_summary="2", parent_id=a1.id)
            with self.assertRaises(PingPongLoopError):
                tight_svc.publish(from_actor="cell:ws/a", to="role:b", kind="task", payload_summary="3", parent_id=a2.id)
        finally:
            tight_store.close()

        # Disabled (window=0) lets 6 alternating hops pass until TTL governs
        off_svc, off_store, _, _ = make_test_service(ping_pong_window=0)
        try:
            cur = off_svc.publish(from_actor="cell:ws/w", to="role:a", kind="task", payload_summary="0")
            for idx in range(1, 6):
                target = "role:b" if idx % 2 else "role:a"
                cur = off_svc.publish(
                    from_actor="cell:ws/x",
                    to=target,
                    kind="task",
                    payload_summary=str(idx),
                    parent_id=cur.id,
                )
            self.assertEqual(cur.status, "ready")
        finally:
            off_store.close()


if __name__ == "__main__":
    unittest.main()

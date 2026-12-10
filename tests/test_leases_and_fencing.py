"""TDD tests for C6-C9: READ/WRITE/SLOT leases, Kleppmann fencing epochs, and writer-preference."""

from __future__ import annotations

import unittest

from agent_bus.domain import LeaseModeConflictError, StaleFencingEpochError
from fakes import make_test_service


class LeasesAndFencingTests(unittest.TestCase):
    def setUp(self) -> None:
        self.svc, self.store, self.clock, self.id_gen = make_test_service()

    def tearDown(self) -> None:
        self.store.close()

    # C6: Shared READ concurrency, exclusive WRITE exclusion, TTL auto-expiry
    def test_c6_shared_read_exclusive_write_and_ttl_expiry(self) -> None:
        r1 = self.svc.acquire_lease(resource="tree:billing-api", holder="cell:ws/r1", mode="READ", ttl_seconds=60)
        r2 = self.svc.acquire_lease(resource="tree:billing-api", holder="cell:ws/r2", mode="READ", ttl_seconds=60)
        self.assertTrue(r1.acquired)
        self.assertTrue(r2.acquired)

        # Writer blocked while readers active
        w_blocked = self.svc.acquire_lease(
            resource="tree:billing-api",
            holder="cell:ws/w1",
            mode="WRITE",
            ttl_seconds=60,
            enqueue_on_block=False,
        )
        self.assertFalse(w_blocked.acquired)
        self.assertEqual(w_blocked.reason, "blocked_by_active_lease")

        # Advance past TTL -> readers expire automatically without daemon
        self.clock.advance(seconds=61)
        w_ok = self.svc.acquire_lease(resource="tree:billing-api", holder="cell:ws/w1", mode="WRITE", ttl_seconds=60)
        self.assertTrue(w_ok.acquired)
        assert w_ok.lease is not None
        self.assertEqual(w_ok.lease.fencing_epoch, 1)

        # New reader blocked by active writer
        r3 = self.svc.acquire_lease(resource="tree:billing-api", holder="cell:ws/r3", mode="READ", ttl_seconds=60)
        self.assertFalse(r3.acquired)
        self.assertEqual(r3.reason, "blocked_by_active_writer")

    # C7: Kleppmann monotonic fencing epochs & stale-epoch rejection on publish
    def test_c7_monotonic_fencing_epoch_and_fail_closed_publish(self) -> None:
        w1 = self.svc.acquire_lease(resource="tree:app", holder="cell:ws/exec-a", mode="WRITE", ttl_seconds=30)
        assert w1.acquired and w1.lease is not None
        self.assertEqual(w1.lease.fencing_epoch, 1)

        # Valid fenced publish succeeds while lease active
        env1 = self.svc.publish(
            from_actor="cell:ws/exec-a",
            to="role:verifier",
            kind="result",
            payload_summary="Epoch 1 commit",
            fencing_resource="tree:app",
            fencing_epoch=1,
        )
        self.assertEqual(env1.fencing_epoch, 1)

        # exec-a stalls past TTL; exec-b acquires WRITE -> epoch increments to 2
        self.clock.advance(seconds=31)
        w2 = self.svc.acquire_lease(resource="tree:app", holder="cell:ws/exec-b", mode="WRITE", ttl_seconds=60)
        assert w2.acquired and w2.lease is not None
        self.assertEqual(w2.lease.fencing_epoch, 2)

        # Zombie exec-a wakes up and tries to publish with stale epoch=1 -> fail-closed!
        with self.assertRaises(StaleFencingEpochError):
            self.svc.publish(
                from_actor="cell:ws/exec-a",
                to="role:verifier",
                kind="result",
                payload_summary="Stale zombie write",
                fencing_resource="tree:app",
                fencing_epoch=1,
            )

        # Release exec-b and re-acquire -> epoch MUST increment to 3 (never resets)
        self.assertTrue(self.svc.release_lease(lease_id=w2.lease.lease_id, holder="cell:ws/exec-b"))
        w3 = self.svc.acquire_lease(resource="tree:app", holder="cell:ws/exec-a", mode="WRITE", ttl_seconds=60)
        assert w3.acquired and w3.lease is not None
        self.assertEqual(w3.lease.fencing_epoch, 3)

    # C8: Writer-preference fairness prevents reader starvation and self-heals on wait-TTL expiry
    def test_c8_writer_preference_blocks_new_readers_and_self_heals(self) -> None:
        r1 = self.svc.acquire_lease(resource="tree:shared", holder="cell:ws/r1", mode="READ", ttl_seconds=120)
        assert r1.acquired and r1.lease is not None

        # Writer tries to acquire WRITE -> blocked and enqueued as write-waiter (wait_ttl=30s)
        w_wait = self.svc.acquire_lease(
            resource="tree:shared",
            holder="cell:ws/w1",
            mode="WRITE",
            ttl_seconds=120,
            enqueue_on_block=True,
            wait_ttl_seconds=30,
        )
        self.assertFalse(w_wait.acquired)
        self.assertTrue(w_wait.queued_write)

        # New reader r2 is blocked by waiting writer (prevents starvation)
        r2_blocked = self.svc.acquire_lease(resource="tree:shared", holder="cell:ws/r2", mode="READ", ttl_seconds=60)
        self.assertFalse(r2_blocked.acquired)
        self.assertEqual(r2_blocked.reason, "blocked_by_waiting_writer")

        # Existing reader r1 can still renew its own active READ lease
        r1_renewed = self.svc.acquire_lease(resource="tree:shared", holder="cell:ws/r1", mode="READ", ttl_seconds=120)
        self.assertTrue(r1_renewed.acquired)

        # If waiting writer crashes and wait_ttl expires -> new reader r2 is unblocked (zero deadlock)
        self.clock.advance(seconds=31)
        r2_ok = self.svc.acquire_lease(resource="tree:shared", holder="cell:ws/r2", mode="READ", ttl_seconds=60)
        self.assertTrue(r2_ok.acquired)

    # C9: SLOT semaphore enforces capacity=K and rejects mode/capacity conflicts
    def test_c9_slot_semaphore_capacity_and_mode_conflict(self) -> None:
        s1 = self.svc.acquire_lease(resource="pool:gpu", holder="cell:ws/c1", mode="SLOT", capacity=2, ttl_seconds=60)
        s2 = self.svc.acquire_lease(resource="pool:gpu", holder="cell:ws/c2", mode="SLOT", capacity=2, ttl_seconds=60)
        s3 = self.svc.acquire_lease(resource="pool:gpu", holder="cell:ws/c3", mode="SLOT", capacity=2, ttl_seconds=60)
        self.assertTrue(s1.acquired)
        self.assertTrue(s2.acquired)
        self.assertFalse(s3.acquired)
        self.assertEqual(s3.reason, "pool_exhausted")

        # Mixing WRITE on an active SLOT pool fails closed
        with self.assertRaises(LeaseModeConflictError):
            self.svc.acquire_lease(resource="pool:gpu", holder="cell:ws/c4", mode="WRITE", ttl_seconds=60)

        # Mismatched capacity on active SLOT pool fails closed
        with self.assertRaises(LeaseModeConflictError):
            self.svc.acquire_lease(resource="pool:gpu", holder="cell:ws/c4", mode="SLOT", capacity=4, ttl_seconds=60)


if __name__ == "__main__":
    unittest.main()

import sys
import threading
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from lease_model import (
    BundleDelivery, DeliveryState, DurableBridgeInbox, DurableReceiveQueue,
    LeaseError, QueueBackpressure,
)

NOW = 1_800_000_000


class DaemonReceiveLeaseTests(unittest.TestCase):
    def setUp(self):
        self.queue = DurableReceiveQueue(max_pending_bytes=100)
        self.queue.enqueue(BundleDelivery("b1", "eid:app", b"hello", NOW + 100))

    def lease(self, owner="a", request="req-a", now=NOW, endpoint="eid:app", duration=10):
        return self.queue.lease_next(endpoint=endpoint, owner_id=owner,
                                     request_id=request, now=now, lease_duration=duration)

    def lease(self, owner="a", request="req-a", now=NOW, endpoint="eid:app", duration=10):
        return self.queue.lease_next(endpoint=endpoint, owner_id=owner,
                                     request_id=request, now=now, lease_duration=duration)

    def test_endpoint_delivery_is_a_lease_not_a_destructive_pop(self):
        lease = self.lease("bridge-a", "poll-1")
        self.assertIsNotNone(lease)
        self.assertEqual(self.queue.state("b1"), DeliveryState.LEASED)
        self.assertEqual(self.queue.pending_bytes(), 5)

    def test_only_one_live_lease_for_one_bundle(self):
        self.assertIsNotNone(self.lease("a", "req-a"))
        self.assertIsNone(self.lease("b", "req-b"))

    def test_lost_lease_response_retries_same_request_and_returns_same_lease(self):
        first = self.lease("a", "poll-001")
        retry = self.lease("a", "poll-001", now=NOW+1)
        self.assertEqual(first, retry)
        self.assertIsNone(self.lease("a", "poll-002", now=NOW+1))

    def test_same_request_id_cannot_be_reused_for_another_endpoint(self):
        self.lease("a", "poll")
        with self.assertRaisesRegex(LeaseError, "different_endpoint"):
            self.lease("a", "poll", now=NOW+1, endpoint="eid:other")

    def test_concurrent_consumers_cannot_both_lease_same_bundle(self):
        barrier = threading.Barrier(12)
        results, errors = [], []
        def acquire(index):
            try:
                barrier.wait(timeout=2)
                results.append(self.lease(f"consumer-{index}", f"request-{index}"))
            except Exception as exc:
                errors.append(exc)
        threads = [threading.Thread(target=acquire, args=(i,)) for i in range(12)]
        for thread in threads: thread.start()
        for thread in threads: thread.join(timeout=3)
        self.assertFalse(errors, errors)
        self.assertTrue(all(not thread.is_alive() for thread in threads))
        self.assertEqual(sum(result is not None for result in results), 1)

    def test_restore_rejects_acked_entry_without_receipt(self):
        self.lease()
        snap = self.queue.snapshot()
        row = snap["entries"][0]
        row.update(state=DeliveryState.ACKED.value, ack=None, lease_id=None,
                   owner_id=None, lease_request_id=None, leased_at=None, lease_until=None)
        with self.assertRaisesRegex(LeaseError, "invalid_restored_acknowledged_entry"):
            DurableReceiveQueue.restore(snap)

    def test_restore_rejects_lease_with_generation_mismatch(self):
        lease = self.lease()
        snap = self.queue.snapshot()
        snap["entries"][0]["generation"] = lease.generation + 1
        with self.assertRaisesRegex(LeaseError, "invalid_restored_active_lease"):
            DurableReceiveQueue.restore(snap)

    def test_unacknowledged_lease_survives_queue_restart(self):
        lease = self.lease()
        restored = DurableReceiveQueue.restore(self.queue.snapshot())
        self.assertEqual(restored.state("b1"), DeliveryState.LEASED)
        self.assertIsNone(restored.lease_next(endpoint="eid:app", owner_id="b",
                                              request_id="req-b", now=NOW+1, lease_duration=10))
        retry = restored.lease_next(endpoint="eid:app", owner_id="b",
                                    request_id="req-b", now=NOW+10, lease_duration=10)
        self.assertEqual(retry.generation, lease.generation + 1)

    def test_lease_expiry_redelivers_instead_of_dropping(self):
        first = self.lease()
        second = self.lease("b", "req-b", now=NOW+10)
        self.assertEqual(second.payload, first.payload)
        self.assertGreater(second.generation, first.generation)

    def test_stale_lease_cannot_ack_after_reassignment(self):
        first = self.lease()
        second = self.lease("b", "req-b", now=NOW+10)
        inbox = DurableBridgeInbox()
        inbox.commit(first)
        with self.assertRaisesRegex(LeaseError, "stale_or_foreign"):
            inbox.ack_after_commit(self.queue, first, now=NOW+10)
        good = inbox.ack_after_commit(self.queue, second, now=NOW+11)
        self.assertEqual(good.owner_id, "b")

    def test_ack_before_inbox_commit_is_rejected(self):
        lease = self.lease()
        inbox = DurableBridgeInbox()
        with self.assertRaisesRegex(LeaseError, "before_durable_inbox_commit"):
            inbox.ack_after_commit(self.queue, lease, now=NOW+1)

    def test_bridge_rejects_payload_digest_mismatch_before_journal_commit(self):
        lease = self.lease()
        forged = type(lease)(
            lease.bundle_id, lease.endpoint, b"tampered", lease.payload_digest,
            lease.lease_id, lease.generation, lease.owner_id, lease.request_id,
            lease.leased_at, lease.lease_until, lease.bundle_expires_at,
        )
        with self.assertRaisesRegex(LeaseError, "payload_digest_mismatch"):
            DurableBridgeInbox().commit(forged)

    def test_commit_then_ack_is_the_required_order(self):
        lease = self.lease()
        inbox = DurableBridgeInbox()
        receipt = inbox.commit(lease)
        ack = inbox.ack_after_commit(self.queue, lease, now=NOW+1)
        self.assertEqual(ack.journal_receipt_id, receipt.journal_receipt_id)
        self.assertEqual(self.queue.state("b1"), DeliveryState.ACKED)

    def test_lost_ack_response_is_idempotent_for_exact_receipt(self):
        lease = self.lease()
        inbox = DurableBridgeInbox()
        inbox.commit(lease)
        first = inbox.ack_after_commit(self.queue, lease, now=NOW+1)
        second = inbox.ack_after_commit(self.queue, lease, now=NOW+2)
        self.assertEqual(first, second)

    def test_ack_with_conflicting_journal_receipt_is_rejected(self):
        lease = self.lease()
        inbox = DurableBridgeInbox()
        receipt = inbox.commit(lease)
        self.queue.ack(lease, journal_receipt_id=receipt.journal_receipt_id,
                       journal_record_digest=receipt.journal_record_digest, now=NOW+1)
        with self.assertRaisesRegex(LeaseError, "conflicting_or_stale_ack"):
            self.queue.ack(lease, journal_receipt_id="other",
                           journal_record_digest="b"*64, now=NOW+2)

    def test_ack_after_lease_expiry_is_rejected(self):
        lease = self.lease()
        inbox = DurableBridgeInbox(); inbox.commit(lease)
        with self.assertRaisesRegex(LeaseError, "lease_expired"):
            inbox.ack_after_commit(self.queue, lease, now=NOW+10)

    def test_ack_from_wrong_consumer_is_rejected(self):
        lease = self.lease()
        inbox = DurableBridgeInbox(); receipt = inbox.commit(lease)
        forged = type(lease)(
            lease.bundle_id, lease.endpoint, lease.payload, lease.payload_digest,
            lease.lease_id, lease.generation, "b", lease.request_id,
            lease.leased_at, lease.lease_until, lease.bundle_expires_at,
        )
        with self.assertRaisesRegex(LeaseError, "stale_or_foreign"):
            self.queue.ack(forged, journal_receipt_id=receipt.journal_receipt_id,
                           journal_record_digest=receipt.journal_record_digest, now=NOW+1)

    def test_nack_releases_lease_without_deleting_bundle(self):
        lease = self.lease()
        self.queue.nack(lease, now=NOW+1)
        self.assertEqual(self.queue.state("b1"), DeliveryState.AVAILABLE)
        redelivered = self.lease("b", "req-b", now=NOW+2)
        self.assertEqual(redelivered.payload, b"hello")

    def test_bundle_expiry_is_terminal_and_distinct_from_ack(self):
        lease = self.lease()
        self.assertIsNone(self.lease("b", "req-b", now=NOW+100))
        self.assertEqual(self.queue.state("b1"), DeliveryState.EXPIRED)
        with self.assertRaisesRegex(LeaseError, "bundle_not_currently_leased|bundle_expired"):
            self.queue.ack(lease, journal_receipt_id="j",
                           journal_record_digest="a"*64, now=NOW+100)

    def test_endpoint_scope_is_enforced(self):
        self.assertIsNone(self.lease(endpoint="eid:other"))

    def test_lease_extension_is_fenced_and_bounded_by_bundle_expiry(self):
        lease = self.lease()
        extended = self.queue.extend_lease(lease, now=NOW+5, extension=50)
        self.assertEqual(extended.lease_until, NOW+60)
        with self.assertRaisesRegex(LeaseError, "lease_expired"):
            self.queue.extend_lease(extended, now=NOW+60, extension=10)

    def test_lease_extension_is_capped_by_bundle_expiry(self):
        lease = self.lease()
        extended = self.queue.extend_lease(lease, now=NOW+5, extension=500)
        self.assertEqual(extended.lease_until, NOW+100)

    def test_enqueue_exact_duplicate_is_idempotent(self):
        self.assertFalse(self.queue.enqueue(BundleDelivery("b1", "eid:app", b"hello", NOW+100)))
        self.assertEqual(self.queue.pending_bytes(), 5)

    def test_bundle_id_conflicting_payload_is_rejected(self):
        with self.assertRaisesRegex(LeaseError, "conflicting_content"):
            self.queue.enqueue(BundleDelivery("b1", "eid:app", b"changed", NOW+100))

    def test_backpressure_rejects_enqueue_without_dropping_existing_bundle(self):
        queue = DurableReceiveQueue(max_pending_bytes=5)
        queue.enqueue(BundleDelivery("b1", "eid:app", b"12345", NOW+100))
        with self.assertRaises(QueueBackpressure):
            queue.enqueue(BundleDelivery("b2", "eid:app", b"x", NOW+100))
        self.assertEqual(queue.pending_bytes(), 5)

    def test_bridge_duplicate_redelivery_after_commit_before_ack_is_idempotent(self):
        lease = self.lease()
        inbox = DurableBridgeInbox(); first = inbox.commit(lease)
        restarted_queue = DurableReceiveQueue.restore(self.queue.snapshot())
        restarted_inbox = DurableBridgeInbox.restore(inbox.snapshot())
        retry = restarted_queue.lease_next(
            endpoint="eid:app", owner_id="b", request_id="req-b",
            now=NOW+10, lease_duration=10)
        second = restarted_inbox.commit(retry)
        self.assertEqual(first, second)
        restarted_inbox.ack_after_commit(restarted_queue, retry, now=NOW+11)
        self.assertEqual(restarted_inbox.dispatch_count["b1"], 0)

    def test_app_dispatch_replay_remains_possible_after_handler_before_checkpoint_crash(self):
        lease = self.lease()
        inbox = DurableBridgeInbox(); inbox.commit(lease)
        # A handler may have applied a side effect before a crash leaves its
        # durable completion marker absent; a replay can execute it again.
        inbox.dispatch("b1")
        recovered = DurableBridgeInbox.restore(inbox.snapshot())
        recovered.dispatch("b1")
        self.assertEqual(recovered.dispatch_count["b1"], 2)

    def test_queue_restart_preserves_acked_tombstone_for_idempotent_retry(self):
        lease = self.lease()
        inbox = DurableBridgeInbox(); inbox.commit(lease)
        first = inbox.ack_after_commit(self.queue, lease, now=NOW+1)
        restored = DurableReceiveQueue.restore(self.queue.snapshot())
        duplicate = restored.ack(lease, journal_receipt_id=first.journal_receipt_id,
                                 journal_record_digest=first.journal_record_digest, now=NOW+2)
        self.assertEqual(first, duplicate)

    def test_unacked_bundle_remains_counted_against_storage_quota_while_leased(self):
        lease = self.lease()
        self.assertEqual(self.queue.pending_bytes(), len(lease.payload))

    def test_zero_and_boolean_lease_duration_rejected(self):
        with self.assertRaises(LeaseError):
            self.lease(duration=0)
        with self.assertRaises(LeaseError):
            self.lease(duration=True)


    def test_expired_request_id_cannot_be_reused_for_another_bundle(self):
        self.queue.enqueue(BundleDelivery("b2", "eid:app", b"world", NOW+100))
        first = self.lease("a", "req-once", now=NOW, duration=5)
        with self.assertRaisesRegex(LeaseError, "request_id_already_used"):
            self.lease("a", "req-once", now=NOW+5, duration=10)
        retry = self.lease("a", "req-new", now=NOW+6, duration=10)
        self.assertEqual(retry.bundle_id, first.bundle_id)

    def test_nack_does_not_free_the_request_idempotency_key(self):
        first = self.lease("a", "req-nack")
        self.queue.nack(first, now=NOW+1)
        with self.assertRaisesRegex(LeaseError, "request_id_already_used"):
            self.lease("a", "req-nack", now=NOW+2)
        second = self.lease("a", "req-nack-new", now=NOW+2)
        self.assertEqual(second.generation, first.generation+1)

    def test_ack_does_not_allow_request_id_to_select_a_later_bundle(self):
        self.queue.enqueue(BundleDelivery("b2", "eid:app", b"world", NOW+100))
        first = self.lease("a", "req-ack")
        inbox = DurableBridgeInbox()
        inbox.commit(first)
        inbox.ack_after_commit(self.queue, first, now=NOW+1)
        with self.assertRaisesRegex(LeaseError, "request_id_already_used"):
            self.lease("a", "req-ack", now=NOW+2)
        next_delivery = self.lease("a", "req-ack-next", now=NOW+2)
        self.assertEqual(next_delivery.bundle_id, "b2")

    def test_request_id_bindings_survive_queue_restart(self):
        first = self.lease("a", "req-persist")
        restored = DurableReceiveQueue.restore(self.queue.snapshot())
        self.assertEqual(
            restored.lease_next(endpoint="eid:app", owner_id="a",
                                request_id="req-persist", now=NOW+1,
                                lease_duration=10),
            first,
        )
        with self.assertRaisesRegex(LeaseError, "request_id_already_used"):
            restored.lease_next(endpoint="eid:app", owner_id="a",
                                request_id="req-persist", now=NOW+10,
                                lease_duration=10)

    def test_restore_rejects_missing_request_binding_for_active_lease(self):
        self.lease()
        snapshot = self.queue.snapshot()
        snapshot["request_bindings"] = []
        with self.assertRaisesRegex(LeaseError, "active_lease_missing_request_binding"):
            DurableReceiveQueue.restore(snapshot)

    def test_snapshot_rejects_capacity_overflow(self):
        snapshot = self.queue.snapshot(); snapshot["max_pending_bytes"] = 1
        with self.assertRaisesRegex(LeaseError, "exceeds_capacity"):
            DurableReceiveQueue.restore(snapshot)


if __name__ == "__main__":
    unittest.main(verbosity=2)

"""Reference model for durable DTN receive leases and acknowledgements.

In-memory only. This is not a dtn7-rs implementation or a durability proof.
It models the daemon-side state contract required to close the destructive
endpoint-pop to bridge-journal loss window.
"""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from threading import RLock
from typing import Mapping
import hashlib


class LeaseError(RuntimeError):
    pass


class QueueBackpressure(LeaseError):
    pass


class DeliveryState(str, Enum):
    AVAILABLE = "available"
    LEASED = "leased"
    ACKED = "acked"
    EXPIRED = "expired"


@dataclass(frozen=True)
class BundleDelivery:
    bundle_id: str
    endpoint: str
    payload: bytes
    expires_at: int

    @property
    def payload_digest(self) -> str:
        return hashlib.sha256(self.payload).hexdigest()


@dataclass(frozen=True)
class ReceiveLease:
    bundle_id: str
    endpoint: str
    payload: bytes
    payload_digest: str
    lease_id: str
    generation: int
    owner_id: str
    request_id: str
    leased_at: int
    lease_until: int
    bundle_expires_at: int


@dataclass(frozen=True)
class AckReceipt:
    bundle_id: str
    payload_digest: str
    endpoint: str
    lease_id: str
    generation: int
    owner_id: str
    request_id: str
    journal_receipt_id: str
    journal_record_digest: str
    acknowledged_at: int


@dataclass
class _Entry:
    delivery: BundleDelivery
    state: DeliveryState = DeliveryState.AVAILABLE
    generation: int = 0
    lease_id: str | None = None
    owner_id: str | None = None
    lease_request_id: str | None = None
    leased_at: int | None = None
    lease_until: int | None = None
    ack: AckReceipt | None = None
    sequence: int = 0


class DurableReceiveQueue:
    """In-memory daemon queue/lease model.

    snapshot()/restore() model logical restart. They do not implement durable
    storage, authentication, trusted time, or actual daemon persistence.
    """

    def __init__(self, *, max_pending_bytes: int = 512 * 1024 * 1024):
        if type(max_pending_bytes) is not int or max_pending_bytes <= 0:
            raise ValueError("max_pending_bytes_must_be_positive_integer")
        self.max_pending_bytes = max_pending_bytes
        self._entries: dict[str, _Entry] = {}
        self._request_bindings: dict[tuple[str, str], str] = {}
        self._next_sequence = 0
        self._lock = RLock()

    def enqueue(self, delivery: BundleDelivery) -> bool:
        if (not isinstance(delivery, BundleDelivery)
                or not isinstance(delivery.bundle_id, str) or not delivery.bundle_id.strip()
                or not isinstance(delivery.endpoint, str) or not delivery.endpoint.strip()
                or not isinstance(delivery.payload, bytes)
                or type(delivery.expires_at) is not int or delivery.expires_at <= 0):
            raise LeaseError("invalid_bundle_delivery")
        with self._lock:
            prior = self._entries.get(delivery.bundle_id)
            if prior is not None:
                old = prior.delivery
                if (old.payload_digest == delivery.payload_digest
                        and old.endpoint == delivery.endpoint
                        and old.expires_at == delivery.expires_at):
                    return False
                raise LeaseError("bundle_id_reused_with_conflicting_content_or_scope")
            if self.pending_bytes() + len(delivery.payload) > self.max_pending_bytes:
                raise QueueBackpressure("daemon_receive_queue_capacity_exceeded")
            self._next_sequence += 1
            self._entries[delivery.bundle_id] = _Entry(delivery, sequence=self._next_sequence)
            return True

    def _reclaim_expired(self, now: int) -> None:
        for entry in self._entries.values():
            if entry.state in (DeliveryState.ACKED, DeliveryState.EXPIRED):
                continue
            if entry.delivery.expires_at <= now:
                entry.state = DeliveryState.EXPIRED
                entry.lease_id = entry.owner_id = entry.lease_request_id = None
                entry.leased_at = entry.lease_until = None
            elif (entry.state is DeliveryState.LEASED
                  and entry.lease_until is not None and entry.lease_until <= now):
                entry.state = DeliveryState.AVAILABLE
                entry.lease_id = entry.owner_id = entry.lease_request_id = None
                entry.leased_at = entry.lease_until = None

    def lease_next(self, *, endpoint: str, owner_id: str, request_id: str,
                   now: int, lease_duration: int) -> ReceiveLease | None:
        if (not isinstance(endpoint, str) or not endpoint.strip()
                or not isinstance(owner_id, str) or not owner_id.strip()
                or not isinstance(request_id, str) or not request_id.strip()):
            raise LeaseError("endpoint_owner_and_request_are_required")
        if any(type(x) is not int for x in (now, lease_duration)) or now < 0 or lease_duration <= 0:
            raise LeaseError("invalid_lease_time_or_duration")
        with self._lock:
            self._reclaim_expired(now)
            # A retry after a lost HTTP response returns the exact active lease.
            for bundle_id, active in self._entries.items():
                if (active.state is DeliveryState.LEASED
                        and active.owner_id == owner_id
                        and active.lease_request_id == request_id):
                    if active.delivery.endpoint != endpoint:
                        raise LeaseError("lease_request_id_reused_with_different_endpoint")
                    return self._to_lease(bundle_id, active)
            request_key = (owner_id, request_id)
            if request_key in self._request_bindings:
                raise LeaseError("lease_request_id_already_used_or_superseded")
            candidates = sorted(
                ((entry.sequence, bundle_id, entry)
                 for bundle_id, entry in self._entries.items()
                 if entry.state is DeliveryState.AVAILABLE
                 and entry.delivery.endpoint == endpoint
                 and entry.delivery.expires_at > now),
                key=lambda item: item[0],
            )
            if not candidates:
                return None
            _sequence, bundle_id, entry = candidates[0]
            entry.generation += 1
            # Predictable token is only a test fixture; production must use an
            # unguessable token and authenticate owner_id.
            entry.lease_id = f"lease:{bundle_id}:{entry.generation}"
            entry.owner_id = owner_id
            entry.lease_request_id = request_id
            entry.leased_at = now
            entry.lease_until = min(now + lease_duration, entry.delivery.expires_at)
            entry.state = DeliveryState.LEASED
            self._request_bindings[request_key] = bundle_id
            return self._to_lease(bundle_id, entry)

    def extend_lease(self, lease: ReceiveLease, *, now: int, extension: int) -> ReceiveLease:
        if type(now) is not int or type(extension) is not int or extension <= 0:
            raise LeaseError("invalid_lease_extension")
        with self._lock:
            entry = self._active_entry(lease, now=now)
            entry.lease_until = min(max(entry.lease_until, now) + extension,
                                    entry.delivery.expires_at)
            return self._to_lease(lease.bundle_id, entry)

    def ack(self, lease: ReceiveLease, *, journal_receipt_id: str,
            journal_record_digest: str, now: int) -> AckReceipt:
        if not isinstance(journal_receipt_id, str) or not journal_receipt_id.strip():
            raise LeaseError("durable_journal_receipt_id_required")
        if not self._is_digest(journal_record_digest):
            raise LeaseError("invalid_journal_record_digest")
        if type(now) is not int or now < 0:
            raise LeaseError("invalid_ack_time")
        with self._lock:
            entry = self._entries.get(lease.bundle_id)
            if entry is None:
                raise LeaseError("unknown_bundle")
            if entry.state is DeliveryState.ACKED:
                receipt = entry.ack
                if receipt is None:
                    raise LeaseError("acked_entry_missing_receipt")
                same = (
                    receipt.lease_id == lease.lease_id
                    and receipt.generation == lease.generation
                    and receipt.owner_id == lease.owner_id
                    and receipt.request_id == lease.request_id
                    and receipt.endpoint == lease.endpoint
                    and receipt.journal_receipt_id == journal_receipt_id
                    and receipt.journal_record_digest == journal_record_digest
                    and receipt.payload_digest == lease.payload_digest
                )
                if same:
                    return receipt
                raise LeaseError("conflicting_or_stale_ack_replay")
            active = self._active_entry(lease, now=now)
            receipt = AckReceipt(
                bundle_id=lease.bundle_id, payload_digest=lease.payload_digest,
                endpoint=lease.endpoint, lease_id=lease.lease_id,
                generation=lease.generation, owner_id=lease.owner_id,
                request_id=lease.request_id, journal_receipt_id=journal_receipt_id,
                journal_record_digest=journal_record_digest, acknowledged_at=now,
            )
            active.ack = receipt
            active.state = DeliveryState.ACKED
            active.lease_id = active.owner_id = active.lease_request_id = None
            active.leased_at = active.lease_until = None
            return receipt

    def nack(self, lease: ReceiveLease, *, now: int) -> None:
        with self._lock:
            entry = self._active_entry(lease, now=now)
            entry.state = DeliveryState.AVAILABLE
            entry.lease_id = entry.owner_id = entry.lease_request_id = None
            entry.leased_at = entry.lease_until = None

    def state(self, bundle_id: str) -> DeliveryState:
        with self._lock:
            entry = self._entries.get(bundle_id)
            if entry is None:
                raise LeaseError("unknown_bundle")
            return entry.state

    def pending_bytes(self) -> int:
        with self._lock:
            return sum(len(entry.delivery.payload) for entry in self._entries.values()
                       if entry.state in (DeliveryState.AVAILABLE, DeliveryState.LEASED))

    def snapshot(self) -> dict:
        with self._lock:
            rows = []
            for bundle_id, entry in sorted(self._entries.items()):
                rows.append({
                    "bundle_id": bundle_id,
                    "endpoint": entry.delivery.endpoint,
                    "payload_hex": entry.delivery.payload.hex(),
                    "expires_at": entry.delivery.expires_at,
                    "state": entry.state.value,
                    "generation": entry.generation,
                    "lease_id": entry.lease_id,
                    "owner_id": entry.owner_id,
                    "lease_request_id": entry.lease_request_id,
                    "leased_at": entry.leased_at,
                    "lease_until": entry.lease_until,
                    "ack": entry.ack.__dict__ if entry.ack else None,
                    "sequence": entry.sequence,
                })
            bindings = [
                {"owner_id": owner, "request_id": request, "bundle_id": bundle}
                for (owner, request), bundle in sorted(self._request_bindings.items())
            ]
            return {"max_pending_bytes": self.max_pending_bytes,
                    "next_sequence": self._next_sequence, "entries": rows,
                    "request_bindings": bindings}

    @classmethod
    def restore(cls, snapshot: Mapping) -> "DurableReceiveQueue":
        try:
            q = cls(max_pending_bytes=snapshot["max_pending_bytes"])
            q._next_sequence = snapshot["next_sequence"]
            rows = snapshot["entries"]
            bindings = snapshot["request_bindings"]
        except (KeyError, TypeError, ValueError) as exc:
            raise LeaseError("malformed_queue_snapshot") from exc
        if type(q._next_sequence) is not int or q._next_sequence < 0:
            raise LeaseError("invalid_restored_queue_sequence")
        for row in rows:
            try:
                delivery = BundleDelivery(
                    row["bundle_id"], row["endpoint"],
                    bytes.fromhex(row["payload_hex"]), row["expires_at"])
                state = DeliveryState(row["state"])
                generation, sequence = row["generation"], row["sequence"]
                lease_id, owner_id = row["lease_id"], row["owner_id"]
                request_id, leased_at = row["lease_request_id"], row["leased_at"]
                lease_until = row["lease_until"]
                ack_raw = row["ack"]
                ack = AckReceipt(**ack_raw) if ack_raw else None
            except (KeyError, TypeError, ValueError) as exc:
                raise LeaseError("malformed_restored_queue_entry") from exc
            if (not delivery.bundle_id or not delivery.endpoint
                    or type(delivery.expires_at) is not int or delivery.expires_at <= 0
                    or type(generation) is not int or generation < 0
                    or type(sequence) is not int or sequence <= 0
                    or sequence > q._next_sequence
                    or delivery.bundle_id in q._entries):
                raise LeaseError("invalid_restored_queue_entry_identity")
            active_fields = (lease_id, owner_id, request_id, leased_at, lease_until)
            if state is DeliveryState.LEASED:
                if (not all(isinstance(value, str) and value.strip()
                            for value in (lease_id, owner_id, request_id))
                        or type(leased_at) is not int or type(lease_until) is not int
                        or lease_until <= leased_at or lease_until > delivery.expires_at
                        or lease_id != f"lease:{delivery.bundle_id}:{generation}"
                        or ack is not None):
                    raise LeaseError("invalid_restored_active_lease")
            elif state is DeliveryState.ACKED:
                if any(value is not None for value in active_fields) or ack is None:
                    raise LeaseError("invalid_restored_acknowledged_entry")
                if (ack.bundle_id != delivery.bundle_id
                        or ack.payload_digest != delivery.payload_digest
                        or ack.endpoint != delivery.endpoint
                        or ack.generation != generation
                        or ack.lease_id != f"lease:{delivery.bundle_id}:{generation}"
                        or not ack.owner_id.strip() or not ack.request_id.strip()
                        or not ack.journal_receipt_id.strip()
                        or not DurableReceiveQueue._is_digest(ack.journal_record_digest)):
                    raise LeaseError("restored_ack_receipt_binding_mismatch")
            elif any(value is not None for value in active_fields) or ack is not None:
                raise LeaseError("inactive_restored_entry_retains_lease_state")
            q._entries[delivery.bundle_id] = _Entry(
                delivery, state, generation, lease_id, owner_id, request_id,
                leased_at, lease_until, ack, sequence)
        for binding in bindings:
            try:
                owner = binding["owner_id"]
                request = binding["request_id"]
                bundle_id = binding["bundle_id"]
            except (KeyError, TypeError) as exc:
                raise LeaseError("malformed_restored_request_binding") from exc
            if (not all(isinstance(value, str) and value.strip()
                        for value in (owner, request, bundle_id))
                    or bundle_id not in q._entries
                    or (owner, request) in q._request_bindings):
                raise LeaseError("invalid_restored_request_binding")
            q._request_bindings[(owner, request)] = bundle_id

        for bundle_id, entry in q._entries.items():
            if entry.state is DeliveryState.LEASED:
                if q._request_bindings.get((entry.owner_id, entry.lease_request_id)) != bundle_id:
                    raise LeaseError("active_lease_missing_request_binding")
            elif entry.state is DeliveryState.ACKED:
                assert entry.ack is not None
                if q._request_bindings.get((entry.ack.owner_id, entry.ack.request_id)) != bundle_id:
                    raise LeaseError("acked_entry_missing_request_binding")
        if q.pending_bytes() > q.max_pending_bytes:
            raise LeaseError("restored_queue_exceeds_capacity")
        return q

    @staticmethod
    def _to_lease(bundle_id: str, entry: _Entry) -> ReceiveLease:
        assert entry.lease_id is not None and entry.owner_id is not None
        assert entry.lease_request_id is not None and entry.leased_at is not None
        assert entry.lease_until is not None
        return ReceiveLease(
            bundle_id, entry.delivery.endpoint, entry.delivery.payload,
            entry.delivery.payload_digest, entry.lease_id, entry.generation,
            entry.owner_id, entry.lease_request_id, entry.leased_at,
            entry.lease_until, entry.delivery.expires_at)

    def _active_entry(self, lease: ReceiveLease, *, now: int) -> _Entry:
        if type(now) is not int or now < 0:
            raise LeaseError("invalid_operation_time")
        entry = self._entries.get(lease.bundle_id)
        if entry is None:
            raise LeaseError("unknown_bundle")
        if entry.state is not DeliveryState.LEASED:
            raise LeaseError("bundle_not_currently_leased")
        if entry.delivery.expires_at <= now:
            self._reclaim_expired(now)
            raise LeaseError("bundle_expired")
        if entry.lease_until is None or entry.lease_until <= now:
            self._reclaim_expired(now)
            raise LeaseError("lease_expired")
        if (entry.lease_id != lease.lease_id or entry.generation != lease.generation
                or entry.owner_id != lease.owner_id
                or entry.lease_request_id != lease.request_id):
            raise LeaseError("stale_or_foreign_lease_fence")
        if (entry.delivery.endpoint != lease.endpoint
                or entry.delivery.payload_digest != lease.payload_digest):
            raise LeaseError("lease_scope_mismatch")
        return entry

    @staticmethod
    def _is_digest(value: str) -> bool:
        return (isinstance(value, str) and len(value) == 64
                and all(char in "0123456789abcdef" for char in value))


@dataclass(frozen=True)
class JournalReceipt:
    bundle_id: str
    endpoint: str
    payload_digest: str
    journal_receipt_id: str
    journal_record_digest: str


class DurableBridgeInbox:
    """In-memory model of bridge journal-before-ACK ordering, not real fsync."""

    def __init__(self) -> None:
        self._records: dict[str, JournalReceipt] = {}
        self.dispatch_count: dict[str, int] = {}

    def commit(self, lease: ReceiveLease) -> JournalReceipt:
        if hashlib.sha256(lease.payload).hexdigest() != lease.payload_digest:
            raise LeaseError("received_payload_digest_mismatch")
        record_digest = hashlib.sha256(
            lease.bundle_id.encode() + b"\0" + lease.endpoint.encode() + b"\0" + lease.payload
        ).hexdigest()
        existing = self._records.get(lease.bundle_id)
        if existing is not None:
            if existing.payload_digest != lease.payload_digest or existing.endpoint != lease.endpoint:
                raise LeaseError("bundle_id_conflicts_with_durable_inbox_record")
            return existing
        receipt = JournalReceipt(
            lease.bundle_id, lease.endpoint, lease.payload_digest,
            f"journal:{lease.bundle_id}", record_digest)
        self._records[lease.bundle_id] = receipt
        self.dispatch_count.setdefault(lease.bundle_id, 0)
        return receipt

    def ack_after_commit(self, queue: DurableReceiveQueue, lease: ReceiveLease, *, now: int) -> AckReceipt:
        receipt = self._records.get(lease.bundle_id)
        if receipt is None:
            raise LeaseError("cannot_ack_before_durable_inbox_commit")
        if receipt.payload_digest != lease.payload_digest or receipt.endpoint != lease.endpoint:
            raise LeaseError("durable_inbox_record_does_not_match_lease")
        return queue.ack(
            lease, journal_receipt_id=receipt.journal_receipt_id,
            journal_record_digest=receipt.journal_record_digest, now=now)

    def dispatch(self, bundle_id: str) -> None:
        if bundle_id not in self._records:
            raise LeaseError("cannot_dispatch_before_durable_inbox_commit")
        self.dispatch_count[bundle_id] += 1

    def snapshot(self) -> dict:
        return {"records": {key: value.__dict__ for key, value in sorted(self._records.items())},
                "dispatch_count": dict(sorted(self.dispatch_count.items()))}

    @classmethod
    def restore(cls, snapshot: Mapping) -> "DurableBridgeInbox":
        inbox = cls()
        inbox._records = {key: JournalReceipt(**value)
                          for key, value in snapshot["records"].items()}
        inbox.dispatch_count = dict(snapshot["dispatch_count"])
        return inbox

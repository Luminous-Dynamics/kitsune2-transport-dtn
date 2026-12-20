# DTN daemon receive lease/ACK contract v0.1

**Research cut:** 2026-12-20  
**Target:** upstream `dtn7-rs` daemon API, consumed by `kitsune2-transport-dtn`.  
**Status:** interface proposal and executable in-memory reference model; no upstream daemon change, durable storage implementation, or wire interoperability is claimed.

## 1. Problem statement

The current `GET /endpoint?<service>` path removes a bundle before the Kitsune2 adapter has durably committed the raw bytes to its receive journal. The adapter's journal protects everything after that local commit, but cannot protect a crash or I/O failure between daemon removal and completion of the HTTP response body read.

The daemon's WebSocket path is not an ACK boundary either: enqueueing a delivery into a bounded in-memory channel and removing it from storage is not proof that the bridge durably received it.

The proposed change is below the adapter: receiving a bundle creates a **lease**, not a destructive pop. The daemon keeps the stored bundle until an authenticated ACK is committed after the adapter's journal write has been durably committed.

## 2. Required semantics

### 2.1 Delivery and lease

- A queued application delivery has a stable BPv7 bundle identity (canonical bundle ID), endpoint/service identity, payload digest, expiration/lifetime, and daemon enqueue sequence.
- A lease is scoped to `(bundle_id, endpoint, owner_id, request_id, lease_generation, lease_id)`.
- `owner_id` is a stable authenticated consumer identity, not a transient process PID. Authentication is a daemon security requirement; a caller-supplied string is not identity proof.
- `request_id` is a client-generated durable idempotency key for one acquisition attempt. Retrying the same lease request after a lost HTTP response returns the same active lease to the same owner rather than leasing a second bundle or hiding the first one until timeout. The request-to-bundle binding is retained after ACK, NACK, timeout and restart; a terminal or superseded request ID cannot be reused to select a different bundle. A new acquisition attempt requires a new request ID.
- `lease_id` is an unguessable token. `lease_generation` is monotonically increasing per bundle and acts as a fencing value. Old lease tokens cannot ACK after the bundle has been reassigned.
- At most one unexpired lease is active for a particular bundle/endpoint delivery.
- Lease extension is explicit, authenticated, bounded by bundle expiry and policy. Silently infinite leases are prohibited.

### 2.2 ACK

ACK is a separate operation. It is accepted only when the supplied lease token/generation/owner/request match the current active lease and the lease has not expired.

ACK carries a **journal receipt** binding at least:

- canonical BPv7 bundle ID;
- endpoint/service identity;
- exact payload digest;
- bridge journal receipt ID;
- bridge journal-record digest;
- lease ID and generation;
- authenticated consumer identity.

The bridge MUST:

1. receive the full bounded payload;
2. validate bundle identity and payload digest;
3. write the raw payload and identity metadata to a temporary journal record;
4. fsync the record;
5. atomically commit/rename the record;
6. fsync the parent journal directory;
7. only then send ACK.

A daemon ACK must atomically mark the delivery acknowledged/remove the payload from the pending delivery queue and persist an ACK receipt/tombstone sufficient to make an exact retry idempotent. ACK response loss is expected: a repeated ACK with the same lease generation and journal receipt returns the original receipt; a conflicting receipt is rejected.

The daemon cannot independently prove that the bridge actually fsynced its journal unless there is a trusted attestation mechanism. The API's journal receipt is an assertion from the authenticated consumer; the protocol's safety value is that the daemon no longer deletes before the consumer explicitly reports its durable commit. The bridge implementation and local journal tests remain responsible for validating that ordering.

### 2.3 NACK, lease timeout and expiry

- NACK releases the active lease but retains the bundle and makes it eligible for redelivery.
- Lease timeout makes an unacknowledged delivery available again. It does not delete the bundle.
- A redelivery increments the lease generation and uses a new lease token. Old ACK/NACK/renew operations are fenced.
- Bundle expiration is a distinct terminal outcome. It must not be conflated with ACK, successful delivery, or silent deletion. Preserve a status/reporting record according to BPv7/daemon policy.
- Backpressure is explicit. If the queue is full, the daemon applies upstream retention/backpressure or returns a defined capacity response; it must not silently drop a bundle it has already accepted.

## 3. Proposed HTTP surface

This is illustrative; upstream maintainers should choose naming and authentication conventions.

### Acquire or retry a lease

`POST /endpoint/lease?service=<service>`

Request fields:

```json
{
  "owner_id": "stable-authenticated-consumer-id",
  "request_id": "durable-client-request-id",
  "lease_duration_seconds": 60
}
```

Response fields include:

```json
{
  "bundle_id": "canonical-bpv7-bundle-id",
  "endpoint": "registered-service-id",
  "payload_b64": "...",
  "payload_sha256": "64-lowercase-hex",
  "lease_id": "opaque-unpredictable-token",
  "lease_generation": 12,
  "owner_id": "stable-authenticated-consumer-id",
  "request_id": "durable-client-request-id",
  "leased_at": 1800000000,
  "lease_until": 1800000060,
  "bundle_expires_at": 1800003600
}
```

An empty queue returns an explicit `204 No Content` (or typed empty result), not an ambiguous success body.

### Renew a lease

`POST /endpoint/lease/renew`

Requires the exact active lease ID, generation, owner, request ID, and a bounded extension. Cannot renew after expiration/reassignment or beyond bundle expiry.

### ACK a lease

`POST /endpoint/ack`

Requires exact lease binding and the durable journal receipt. The response returns the stable ACK receipt. Exact retries return the same result. Stale generation, wrong owner/endpoint/payload, expired token, or conflicting journal receipt are rejected.

### NACK a lease

`POST /endpoint/nack`

Releases the lease only; the bundle remains eligible for retry. Include a bounded retry/backoff hint or reason code, but the daemon retains responsibility for expiry and persistence.

## 4. Crash and ambiguity semantics

| Failure point | Required daemon state | Required bridge behavior | Expected delivery consequence |
|---|---|---|---|
| Before lease is returned | queued/available or leased to same request ID | retry same request ID | no loss; no second lease |
| Lease committed, HTTP response lost | lease remains bound to owner/request | retry same request ID receives same lease | no hidden bundle until timeout |
| Full body read, before local journal commit | lease remains active | retry/renew or allow timeout | redelivery; not ACKed |
| Temp journal written, before file fsync | lease remains active | incomplete temp fails closed; retry delivery | redelivery; do not ACK |
| File fsync done, before rename/commit | lease remains active | recover temp only if format says complete and commit is unambiguous | no ACK until committed record exists |
| Journal commit and directory fsync complete, before ACK request | lease remains active | retry ACK using same receipt | duplicate payload may redeliver if lease expires; inbox deduplicates by bundle ID/digest |
| ACK committed, HTTP ACK response lost | ACKED with tombstone/receipt | retry exact ACK | same ACK receipt, no payload redelivery |
| ACK arrives after lease expired/reassigned | newer generation or available | stale ACK rejected | current owner remains authoritative |
| Bridge crashes after handler side effect but before durable completion | daemon already ACKED because raw bytes journaled | replay may execute handler again unless application operation is idempotent/transactional | at-least-once application dispatch, not exactly-once side effect |
| Bundle lifetime expires before ACK | EXPIRED terminal state | preserve explicit expiry evidence/status | no false success or silent removal |

## 5. Exactly-once boundary

The lease/ACK protocol closes the daemon-pop-to-local-journal durability window when implemented correctly. It does **not** create exactly-once application effects.

After ACK, the bridge owns a durable copy. A crash after a Kitsune2 handler executes but before the bridge records durable completion can cause handler replay. Exactly-once effects require an application transaction that atomically combines its idempotency key/operation record with the side effect, or a transactional provider API. Otherwise the honest guarantee is:

- daemon-to-bridge durable handoff: acknowledged after local journal commit;
- bridge-to-handler: at-least-once;
- application side effects: at-least-once unless application/provider idempotency exists;
- external effect: separate domain-specific receipt/read-back.

Do not claim that BPv7 bundle ID alone proves the application has applied the operation once.

## 6. Minimum implementation invariants

1. No daemon payload deletion before an ACK for the active lease.
2. No ACK for a lease whose generation/owner/request/endpoint/payload does not match current state.
3. No two simultaneously active leases for one bundle delivery.
4. Same `(owner_id, request_id)` retry returns the same active lease after a lost response.
5. Lease timeout requeues; it never drops.
6. ACK exact replay is idempotent; conflicting replay is rejected.
7. NACK retains/requeues.
8. Queue capacity pressure is explicit and non-lossy for previously accepted bundles.
9. Bundle lifetime expiry is represented distinctly from ACK.
10. Daemon restart preserves queued, active lease, ACK and expiration state with a documented persistence boundary.
11. Bridge ACK is invoked only after raw journal commit and directory durability.
12. Bridge journal deduplicates exact canonical BPv7 bundle ID + endpoint + payload digest; a same-ID/different-digest conflict fails closed.

## 7. Required upstream tests before integration

- Two simultaneous consumers racing to lease one bundle: one active lease only.
- Same owner/request retry after response loss returns same lease/token/generation.
- Two owners with different request IDs: no concurrent lease.
- Kill daemon before and after lease persistence.
- Kill bridge before response body completion, after full response, during temp write, after file fsync, after rename, after directory fsync, before ACK send and after ACK server commit.
- Lose ACK HTTP response, then retry exact ACK; stable receipt, no redelivery.
- Let lease expire, acquire newer generation; stale ACK/NACK/renew rejected.
- Restart daemon with queued, leased, ACKED and expired entries.
- Queue capacity exhaustion and lease-held storage accounting.
- Bundle expiry during active lease.
- Wrong endpoint, wrong payload digest, wrong owner, malformed token, malformed bundle ID and request-ID scope reuse.
- Property-based/concurrent state-machine test: no transition reaches ACKED without a matching active lease; no stale generation can mutate a newer lease.
- Real-daemon end-to-end fault injection paired with bridge journal crash tests. Unit-only HTTP mocks are not enough for the destructive storage boundary.

## 8. Compatibility and migration

Keep existing `/endpoint?<service>` temporarily for compatibility but mark it as destructive/legacy and do not use it in the reliability path. The adapter should negotiate a daemon capability/version and refuse to claim loss-window closure if only the legacy destructive endpoint exists.

WebSocket delivery must either adopt the same lease/ACK protocol or explicitly retain weaker semantics. A successful in-memory channel enqueue is not a durable ACK.

## 9. Scope and non-claims

The accompanying Python reference model tests state transitions and idempotency. It does not implement HTTP, BPv7, `dtn7-rs`, durable file/SQLite storage, authentication, BPSec, replicated daemon storage, clock synchronization, or actual power-failure behavior. The TLA+ model is a design artifact and has not been run by TLC/Apalache in this environment. Production claims require upstream code, exact-head CI, real daemon tests, and a kill/power-loss fault campaign.

## 10. Relation to current Kitsune2 DTN work

- PR #4: durable receive-before-dispatch journal after destructive `/endpoint` read.
- PR #9: exclusive local journal ownership; one local consumer process.
- PR #12: pinned-Rust formatting correction; its exact-head checks passed.
- Issue #7: identifies the remaining daemon-side destructive `/endpoint` and in-memory WebSocket handoff boundary.

This proposal is deliberately stacked on PR #12 as a contract/reference tranche. It does not duplicate the envelope work in PR #6 and does not claim to implement the daemon API itself.

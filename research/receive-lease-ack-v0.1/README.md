# DTN daemon receive lease/ACK — reference v0.1

This is a design and executable reference model for the open receive-loss issue in this repository's issue #7.

It addresses the destructive daemon `GET /endpoint?<service>` pop that occurs before the Kitsune2 adapter can commit raw bundle bytes to its durable journal.

## Local validation

Requires Python 3.10+.

```bash
bash run-tests.sh
```

The reference suite contains 36 tests covering lease acquisition, stable request IDs, lease fencing, lost ACK retry, restart snapshots, backpressure, payload identity, expiry, multiple consumers, and the distinction between durable bridge handoff and exactly-once application effects.

## Core rule

`lease -> full payload read -> durable bridge journal record -> journal receipt -> daemon ACK`

A missing ACK causes redelivery. An ACK response lost after daemon commit is retried idempotently. ACK before the bridge's file and directory durability boundary is prohibited by the adapter contract.

## Files

- `lease_model.py` — single-process queue/lease and bridge inbox reference semantics; snapshot/restore is logical only, not actual durable daemon storage.
- `test_lease_model.py` — adversarial state and concurrent consumer tests.
- `spec/ReceiveLeaseAck.tla` — state-machine specification; not TLC/Apalache checked.
- `schemas/` — proposed lease and ACK message schemas, not an upstream accepted API.
- `fixtures/lease-ack-fault-matrix.json` — required real-daemon crash/failure cases.
- `../../docs/DTN_RECEIVE_LEASE_ACK_CONTRACT_V0_1.md` — detailed contract, sequencing, failure semantics, compatibility, and non-claims.

## Guarantee ceiling

The design can close the daemon-pop-to-bridge-journal loss window if the daemon persists leases and only removes acknowledged bundles, and if the bridge ACKs only after its actual durable commit. It changes the risk into at-least-once redelivery when ACK is lost. It does not create exactly-once application effects: the handler may execute before its completion checkpoint commits. That requires application/provider idempotency or a transaction spanning the side effect and operation ledger.

This reference uses a predictable synthetic lease token and caller-supplied consumer IDs for deterministic tests. Production must use an unguessable lease token, authenticated consumer identity, trusted expiry policy, and durable transaction semantics.

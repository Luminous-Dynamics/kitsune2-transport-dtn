# Formal model note

`ReceiveLeaseAck.tla` is a bounded transition-system sketch of one bundle's daemon-side queue state. It captures lease acquisition, retry by the same request ID, journal commit before ACK, exact ACK replay, NACK, lease timeout and bundle expiry.

The invariants say that ACKED requires the journal-commit assertion and an ACK transition with the current lease binding. The model does not authenticate the consumer or independently verify fsync. TLC/Apalache were not run for this research increment; do not claim model checking.

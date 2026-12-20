--------------------------- MODULE ReceiveLeaseAck ---------------------------
EXTENDS Naturals, TLC

CONSTANTS MaxGeneration, BundleExpiry
ASSUME MaxGeneration \in Nat
ASSUME BundleExpiry \in Nat

VARIABLES state, generation, owner, requestId, leaseUntil,
          journalCommitted, ackReceipt, now

vars == <<state, generation, owner, requestId, leaseUntil,
          journalCommitted, ackReceipt, now>>

Init ==
    /\ state = "Available"
    /\ generation = 0
    /\ owner = "None"
    /\ requestId = "None"
    /\ leaseUntil = 0
    /\ journalCommitted = FALSE
    /\ ackReceipt = "None"
    /\ now = 0

Acquire(o, r, duration) ==
    /\ state = "Available"
    /\ now < BundleExpiry
    /\ o # "None"
    /\ r # "None"
    /\ duration \in Nat \ {0}
    /\ generation < MaxGeneration
    /\ state' = "Leased"
    /\ generation' = generation + 1
    /\ owner' = o
    /\ requestId' = r
    /\ leaseUntil' = Min(now + duration, BundleExpiry)
    /\ ackReceipt' = "None"
    /\ journalCommitted' = FALSE
    /\ UNCHANGED <<now>>

RetryAcquire(o, r) ==
    /\ state = "Leased"
    /\ owner = o
    /\ requestId = r
    /\ now < leaseUntil
    /\ UNCHANGED vars

JournalCommit(o, r, gen) ==
    /\ state = "Leased"
    /\ owner = o
    /\ requestId = r
    /\ generation = gen
    /\ now < leaseUntil
    /\ journalCommitted' = TRUE
    /\ UNCHANGED <<state, generation, owner, requestId, leaseUntil,
                    ackReceipt, now>>

Ack(o, r, gen, receipt) ==
    /\ state = "Leased"
    /\ owner = o
    /\ requestId = r
    /\ generation = gen
    /\ now < leaseUntil
    /\ journalCommitted
    /\ receipt # "None"
    /\ state' = "Acked"
    /\ ackReceipt' = receipt
    /\ UNCHANGED <<generation, owner, requestId, leaseUntil,
                    journalCommitted, now>>

RetryAck(receipt) ==
    /\ state = "Acked"
    /\ ackReceipt = receipt
    /\ UNCHANGED vars

Nack(o, r, gen) ==
    /\ state = "Leased"
    /\ owner = o
    /\ requestId = r
    /\ generation = gen
    /\ now < leaseUntil
    /\ state' = "Available"
    /\ owner' = "None"
    /\ requestId' = "None"
    /\ leaseUntil' = 0
    /\ UNCHANGED <<generation, journalCommitted, ackReceipt, now>>

LeaseTimeout ==
    /\ state = "Leased"
    /\ now >= leaseUntil
    /\ now < BundleExpiry
    /\ state' = "Available"
    /\ owner' = "None"
    /\ requestId' = "None"
    /\ leaseUntil' = 0
    /\ UNCHANGED <<generation, journalCommitted, ackReceipt, now>>

BundleExpire ==
    /\ state \in {"Available", "Leased"}
    /\ now >= BundleExpiry
    /\ state' = "Expired"
    /\ owner' = "None"
    /\ requestId' = "None"
    /\ leaseUntil' = 0
    /\ UNCHANGED <<generation, journalCommitted, ackReceipt, now>>

AdvanceTime(t) ==
    /\ t \in Nat
    /\ t >= now
    /\ now' = t
    /\ UNCHANGED <<state, generation, owner, requestId, leaseUntil,
                    journalCommitted, ackReceipt>>

Next ==
    \/ \E o \in {"consumerA", "consumerB"},
          r \in {"requestA", "requestB"},
          duration \in {1, 5, 10} : Acquire(o, r, duration)
    \/ \E o \in {"consumerA", "consumerB"}, r \in {"requestA", "requestB"} : RetryAcquire(o, r)
    \/ \E o \in {"consumerA", "consumerB"}, r \in {"requestA", "requestB"}, gen \in Nat : JournalCommit(o, r, gen)
    \/ \E o \in {"consumerA", "consumerB"}, r \in {"requestA", "requestB"}, receipt \in {"journalA", "journalB"}, gen \in Nat : Ack(o, r, gen, receipt)
    \/ \E receipt \in {"journalA", "journalB"} : RetryAck(receipt)
    \/ \E o \in {"consumerA", "consumerB"}, r \in {"requestA", "requestB"}, gen \in Nat : Nack(o, r, gen)
    \/ LeaseTimeout
    \/ BundleExpire
    \/ \E t \in {0, 1, 5, 10, 20} : AdvanceTime(t)

TypeOK ==
    /\ state \in {"Available", "Leased", "Acked", "Expired"}
    /\ generation \in Nat
    /\ owner \in {"None", "consumerA", "consumerB"}
    /\ requestId \in {"None", "requestA", "requestB"}
    /\ leaseUntil \in Nat
    /\ journalCommitted \in BOOLEAN
    /\ ackReceipt \in {"None", "journalA", "journalB"}
    /\ now \in Nat

Safety ==
    /\ (state = "Acked" => journalCommitted)
    /\ (state = "Acked" => ackReceipt # "None")
    /\ (state = "Leased" => owner # "None" /\ requestId # "None")
    /\ (state \in {"Available", "Expired"} => owner = "None")
    /\ (state = "Expired" => now >= BundleExpiry)

Spec == Init /\ [][Next]_vars
THEOREM Spec => []TypeOK
THEOREM Spec => []Safety
=============================================================================

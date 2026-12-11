----------------------------- MODULE OwnerCopyReseal -------------------------
EXTENDS Naturals, Sequences

CONSTANTS RetryLanded, PassUnknown, ShiftRetry
VARIABLES width, phase, prefix, writes, addresses, later
vars == <<width, phase, prefix, writes, addresses, later>>

Init ==
    /\ width \in 1..2
    /\ phase = "ready"
    /\ prefix = 0
    /\ writes = <<>>
    /\ addresses = <<>>
    /\ later = FALSE

Unknown ==
    /\ phase = "ready"
    /\ phase' = "unknown"
    /\ prefix' \in 0..width
    /\ writes' = SubSeq(<<1, 2>>, 1, prefix')
    /\ addresses' = writes'
    /\ UNCHANGED <<width, later>>

Reseal ==
    /\ phase = "unknown"
    /\ phase' = IF prefix = width /\ ~RetryLanded THEN "copied" ELSE "missing"
    /\ UNCHANGED <<width, prefix, writes, addresses, later>>

Retry ==
    /\ phase = "missing"
    /\ phase' = "copied"
    /\ LET start == IF RetryLanded THEN 1 ELSE prefix + 1
           shift == IF ShiftRetry THEN 1 ELSE 0
       IN /\ writes' = writes \o SubSeq(<<1, 2>>, start, width)
          /\ addresses' = addresses \o SubSeq(<<1, 2, 3>>, start + shift, width + shift)
    /\ UNCHANGED <<width, prefix, later>>

Later ==
    /\ phase = "copied" \/ (PassUnknown /\ phase = "unknown")
    /\ later' = TRUE
    /\ UNCHANGED <<width, phase, prefix, writes, addresses>>

Next == Unknown \/ Reseal \/ Retry \/ Later
Spec == Init /\ [][Next]_vars

CopyOnce == Len(writes) <= width /\ \A i \in 1..Len(writes): writes[i] = i
OriginalAddresses == addresses = writes
X4CopyBeforeLater == later => Len(writes) = width

=============================================================================

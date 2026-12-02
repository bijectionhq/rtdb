------------------------ MODULE RTDBTakeoverReceipts -------------------------
EXTENDS RTDBTakeover

Slots == 1..2
Attempts == (1..MaxEpoch) \X Slots
NoAttempt == <<0, 0>>

VARIABLES staged, committedNames, receipt, basis, directory, committedDuringOutage
receiptVars == <<vars, staged, committedNames, receipt, basis, directory, committedDuringOutage>>

ReceiptsInit ==
    /\ Init
    /\ staged = [w \in Writers |-> NoAttempt]
    /\ committedNames = <<>>
    /\ directory = TRUE /\ committedDuringOutage = FALSE
    /\ receipt = [requested |-> NoAttempt, returned |-> NoAttempt, closed |-> FALSE]
    /\ basis = [attempt |-> NoAttempt, cut |-> 0, applied |-> 0]

Names == {committedNames[p] : p \in DOMAIN committedNames}

IndexOf(attempt) ==
    IF attempt \in Names
    THEN CHOOSE p \in DOMAIN committedNames : committedNames[p] = attempt
    ELSE 0

Stage(w, slot) ==
    LET attempt == <<nodes[w].seen, slot>> IN
    /\ nodes[w].phase = "writable" /\ nodes[w].pending = 0
    /\ staged[w] = NoAttempt /\ attempt \in Attempts /\ attempt \notin Names
    /\ staged' = [staged EXCEPT ![w] = attempt]
    /\ UNCHANGED <<vars, committedNames, receipt, basis, directory, committedDuringOutage>>

CommitStaged(w) ==
    /\ staged[w] # NoAttempt /\ staged[w] \notin Names /\ staged[w][1] = nodes[w].seen
    /\ AppendBatch(w, 0)
    /\ committedNames' = Append(committedNames, staged[w])
    /\ committedDuringOutage' = (committedDuringOutage \/ ~directory)
    /\ UNCHANGED <<staged, receipt, basis, directory>>

ReturnReceipt(w, returned) ==
    LET request == staged[w]
        at == IndexOf(returned)
    IN
    /\ receipt.requested = NoAttempt /\ request # NoAttempt
    /\ at > 0 /\ at <= nodes[w].applied
    /\ IF Control = "receipt-reuses-slot" THEN request[2] = returned[2] ELSE request = returned
    /\ receipt' = [requested |-> request, returned |-> returned, closed |-> FALSE]
    /\ UNCHANGED <<vars, staged, committedNames, basis, directory, committedDuringOutage>>

ReturnClosed(w) ==
    LET request == staged[w]
        at == IndexOf(request)
    IN
    /\ receipt.requested = NoAttempt /\ request # NoAttempt
    /\ request[1] < authority.epoch
    /\ IF Control = "close-before-cover"
       THEN at = 0 \/ nodes[w].applied < at
       ELSE nodes[w].applied = LogHead /\ at = 0
    /\ receipt' = [requested |-> request, returned |-> NoAttempt, closed |-> TRUE]
    /\ UNCHANGED <<vars, staged, committedNames, basis, directory, committedDuringOutage>>

ReturnBasis(w) ==
    LET request == staged[w]
        at == IndexOf(request)
    IN
    /\ basis.attempt = NoAttempt /\ request # NoAttempt
    /\ at > 0 \/ Control = "basis-from-intake"
    /\ at <= nodes[w].applied \/ Control = "basis-before-apply"
    /\ basis' = [attempt |-> request, cut |-> IF at > 0 THEN at ELSE request[2],
                 applied |-> nodes[w].applied]
    /\ UNCHANGED <<vars, staged, committedNames, receipt, directory, committedDuringOutage>>

ResetStaged(w) ==
    /\ staged[w] # NoAttempt
    /\ nodes[w].pending = 0 \/ nodes[w].seen < authority.epoch
    /\ staged' = [staged EXCEPT ![w] = NoAttempt]
    /\ UNCHANGED <<vars, committedNames, receipt, basis, directory, committedDuringOutage>>

LoseDirectory ==
    /\ Control = "directory-outage-witness" /\ directory
    /\ directory' = FALSE
    /\ UNCHANGED <<vars, staged, committedNames, receipt, basis, committedDuringOutage>>

ReceiptNext ==
    \/ LoseDirectory
    \/ /\ Tick
       /\ UNCHANGED <<staged, committedNames, receipt, basis, directory, committedDuringOutage>>
    \/ \E w \in Writers:
        \/ /\ (directory /\ Claim(w)) \/ Install(w) \/ Apply(w) \/ Serve(w) \/ Acknowledge(w)
           /\ UNCHANGED <<staged, committedNames, receipt, basis, directory, committedDuringOutage>>
        \/ CommitStaged(w) \/ ReturnClosed(w) \/ ReturnBasis(w) \/ ResetStaged(w)
        \/ \E slot \in Slots : Stage(w, slot)
        \/ \E returned \in Names : ReturnReceipt(w, returned)

ReceiptSpec == ReceiptsInit /\ [][ReceiptNext]_receiptVars

ReceiptNamesTheAttempt == receipt.returned = NoAttempt \/ receipt.requested = receipt.returned
BasisNamesCommittedAttempt == basis.attempt = NoAttempt \/ IndexOf(basis.attempt) = basis.cut
BasisAppearsAfterApply == basis.attempt = NoAttempt \/ basis.cut <= basis.applied
ClosedReceiptIsAbsent == receipt.closed => IndexOf(receipt.requested) = 0
NeverServesDuringOutage == ~(~directory /\ committedDuringOutage /\ receipt.returned # NoAttempt)
=============================================================================

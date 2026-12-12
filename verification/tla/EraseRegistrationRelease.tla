------------------------------ MODULE EraseRegistrationRelease ------------------------------
EXTENDS Naturals
CONSTANT Bug
VARIABLES received, admitted, decision, registered, pending
vars == <<received, admitted, decision, registered, pending>>

Init ==
    /\ received \in BOOLEAN
    /\ admitted = received
    /\ decision \in (IF received THEN {"open", "commit"} ELSE {"open"})
    /\ ~registered
    /\ pending \in (IF received /\ decision = "open" THEN BOOLEAN ELSE {FALSE})

ResolvePreviousAppend ==
    /\ pending
    /\ ~pending'
    /\ decision' \in {"open", "commit"}
    /\ UNCHANGED <<received, admitted, registered>>

Register ==
    /\ ~registered
    /\ (~pending \/ Bug = "BypassAppend")
    /\ registered'
    /\ admitted' = admitted
    /\ decision' = IF decision = "open" /\ ~received /\ Bug # "KeepUnreceived"
                   THEN "void"
                   ELSE decision
    /\ UNCHANGED <<received, pending>>

LateGrantReply ==
    /\ registered /\ ~received /\ ~admitted /\ Bug = "AcceptLate"
    /\ admitted'
    /\ UNCHANGED <<received, decision, registered, pending>>

Next == ResolvePreviousAppend \/ Register \/ LateGrantReply
Spec == Init /\ [][Next]_vars

UnreceivedReleasesAtRegistration == registered /\ ~received => decision = "void"
NoWriteOnReleasedRange == decision = "void" => ~admitted
ReceivedGrantPreserved == received => decision # "void"
PreviousAppendSettled == registered => ~pending
============================================================================================

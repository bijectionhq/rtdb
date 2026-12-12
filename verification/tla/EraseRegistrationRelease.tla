------------------------------ MODULE EraseRegistrationRelease ------------------------------
EXTENDS Naturals
CONSTANT Bug
VARIABLES received, admitted, decision, registered
vars == <<received, admitted, decision, registered>>

Init ==
    /\ received \in BOOLEAN
    /\ admitted = received
    /\ decision \in (IF received THEN {"open", "commit"} ELSE {"open"})
    /\ ~registered

Register ==
    /\ ~registered
    /\ registered'
    /\ admitted' = admitted
    /\ decision' = IF decision = "open" /\ ~received /\ Bug # "KeepUnreceived"
                   THEN "void"
                   ELSE decision
    /\ UNCHANGED received

LateGrantReply ==
    /\ registered /\ ~received /\ ~admitted /\ Bug = "AcceptLate"
    /\ admitted'
    /\ UNCHANGED <<received, decision, registered>>

Next == Register \/ LateGrantReply
Spec == Init /\ [][Next]_vars

UnreceivedReleasesAtRegistration == registered /\ ~received => decision = "void"
NoWriteOnReleasedRange == decision = "void" => ~admitted
ReceivedGrantPreserved == received => decision # "void"
============================================================================================

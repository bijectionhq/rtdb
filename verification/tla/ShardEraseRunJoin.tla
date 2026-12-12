------------------------------ MODULE ShardEraseRunJoin ------------------------------
EXTENDS Naturals

CONSTANT Bug
VARIABLES phase, leaders, retries, authority, leaked
vars == <<phase, leaders, retries, authority, leaked>>

Init ==
    /\ phase = "opening"
    /\ leaders = 0 /\ retries = 0
    /\ authority \in {"same", "other"}
    /\ ~leaked

Start ==
    /\ phase = "opening"
    /\ phase' = "running"
    /\ leaders' = 1
    /\ UNCHANGED <<retries, authority, leaked>>

Retry ==
    /\ phase = "running"
    /\ phase' = "joined"
    /\ leaders' = IF Bug = "SecondRun" THEN leaders + 1 ELSE leaders
    /\ retries' = IF authority = "same" \/ Bug = "IgnoreAuthority" THEN 1 ELSE 0
    /\ UNCHANGED <<authority, leaked>>

Finish ==
    /\ phase = "joined"
    /\ phase' = "ended"
    /\ leaders' = 0
    /\ leaked' = authority # "same" /\ retries # 0
    /\ UNCHANGED <<authority, retries>>

Next == Start \/ Retry \/ Finish
Spec == Init /\ [][Next]_vars
OneLiveRun == leaders <= 1
AuthorizedReplay == ~leaked
======================================================================================

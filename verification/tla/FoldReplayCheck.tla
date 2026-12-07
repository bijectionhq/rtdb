----------------------- MODULE FoldReplayCheck ------------------------------
EXTENDS Naturals
CONSTANT Mutation
VARIABLES state, head, announces, phase, readCut

Replay == INSTANCE RecoveryReplay WITH
    floor <- state.floor, selected <- 0, previous <- 0,
    observedFloor <- 0, tailFloor <- 0, refreshed <- FALSE

Vars == <<state, head, announces, phase, readCut>>

Init ==
    /\ state = Replay!FoldReplayInit
    /\ head = 0
    /\ announces = {}
    /\ phase = "serving"
    /\ readCut = 0

Append ==
    /\ phase # "crashed"
    /\ head < 4
    /\ head' = head + 1
    /\ UNCHANGED <<state, announces, phase, readCut>>

Announce ==
    /\ phase = "serving"
    /\ head < 4
    /\ head' = head + 1
    /\ announces' = announces \cup {[through |-> state.cut, at |-> head']}
    /\ UNCHANGED <<state, phase, readCut>>

Apply ==
    /\ phase # "crashed"
    /\ \E at \in 1..head: Replay!FoldReplayApply(state, state', head, at)
    /\ UNCHANGED <<head, announces, phase, readCut>>

Ack ==
    /\ phase # "crashed"
    /\ \E at \in 1..head:
        IF Mutation = "early_ack" THEN state' = [state EXCEPT !.acked = at]
        ELSE Replay!FoldReplayAck(state, state', head, at, TRUE)
    /\ UNCHANGED <<head, announces, phase, readCut>>

Trim ==
    /\ phase = "serving"
    /\ \E retained \in 1..head:
        IF Mutation = "uncovered_trim" THEN state' = [state EXCEPT !.floor = retained]
        ELSE Replay!FoldReplayTrim(state, state', announces, head, retained)
    /\ UNCHANGED <<head, announces, phase, readCut>>

Crash ==
    /\ phase = "serving"
    /\ state.acked > 0
    /\ state' = [state EXCEPT !.cut = 0]
    /\ phase' = "crashed"
    /\ UNCHANGED <<head, announces, readCut>>

Install ==
    /\ phase = "crashed"
    /\ Replay!FoldReplayInstall(state, state', announces, head, head)
    /\ phase' = "installed"
    /\ UNCHANGED <<head, announces, readCut>>

FreshRead ==
    /\ phase = "installed"
    /\ state.cut = head
    /\ phase' = "read"
    /\ readCut' = state.cut
    /\ UNCHANGED <<state, head, announces>>

Next == Append \/ Announce \/ Apply \/ Ack \/ Trim \/ Crash \/ Install \/ FreshRead
Spec == Init /\ [][Next]_Vars

AcknowledgedIsApplied == phase = "crashed" \/ state.acked <= state.cut
RetainedFloorCovered == state.floor = 1 \/ Replay!VerifiedBases(announces, state.floor, head, head) # {}
Witness == ~(phase = "read" /\ state.acked > readCut)
=============================================================================

-------------------------- MODULE FirstSplitLiveScan -------------------------
EXTENDS TLC

CONSTANTS HaltDuringScan, CollectHeldRoot
VARIABLES phase, lanes, held, original, compacted, clientCommit

vars == <<phase, lanes, held, original, compacted, clientCommit>>

Init ==
    /\ phase = "Never"
    /\ lanes = TRUE
    /\ held = FALSE
    /\ original = TRUE
    /\ compacted = FALSE
    /\ clientCommit = FALSE

Prepare ==
    /\ phase = "Never"
    /\ phase' = "Prepared"
    /\ lanes' = FALSE
    /\ UNCHANGED <<held, original, compacted, clientCommit>>

StartScan ==
    /\ phase = "Prepared"
    /\ phase' = "Scanning"
    /\ lanes' = ~HaltDuringScan
    /\ held' = TRUE
    /\ UNCHANGED <<original, compacted, clientCommit>>

Commit ==
    /\ phase = "Scanning"
    /\ lanes
    /\ ~clientCommit
    /\ clientCommit' = TRUE
    /\ UNCHANGED <<phase, lanes, held, original, compacted>>

Compact ==
    /\ phase = "Scanning"
    /\ ~compacted
    /\ compacted' = TRUE
    /\ UNCHANGED <<phase, lanes, held, original, clientCommit>>

Collect ==
    /\ compacted
    /\ original
    /\ (CollectHeldRoot \/ ~held)
    /\ original' = FALSE
    /\ UNCHANGED <<phase, lanes, held, compacted, clientCommit>>

Finish ==
    /\ phase = "Scanning"
    /\ original
    /\ phase' = "Covered"
    /\ held' = FALSE
    /\ UNCHANGED <<lanes, original, compacted, clientCommit>>

Place ==
    /\ phase = "Covered"
    /\ phase' = "Placed"
    /\ UNCHANGED <<lanes, held, original, compacted, clientCommit>>

Next == Prepare \/ StartScan \/ Commit \/ Compact \/ Collect \/ Finish \/ Place
Spec == Init /\ [][Next]_vars

ScanDoesNotHaltLanes == phase = "Scanning" => lanes
ScanKeepsSnapshotObjects == phase = "Scanning" => (held /\ original)

=============================================================================

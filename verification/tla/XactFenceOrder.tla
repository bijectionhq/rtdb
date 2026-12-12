------------------------ MODULE XactFenceOrder ------------------------
CONSTANT Mutation
VARIABLES operation, barred, rested, sealed, placed
vars == <<operation, barred, rested, sealed, placed>>

Init ==
    /\ operation \in {"Local", "Remote", "Reopen", "Witness"}
    /\ barred = FALSE
    /\ rested = FALSE
    /\ sealed = FALSE
    /\ placed = FALSE

BarEpoch ==
    /\ ~barred
    /\ operation # "Witness" \/ Mutation = "BarWitness"
    /\ barred' = TRUE
    /\ UNCHANGED <<operation, rested, sealed, placed>>

Rest ==
    /\ ~rested
    /\ operation = "Witness" \/ (operation = "Local" /\ (barred \/ Mutation = "RestFirst"))
    /\ rested' = TRUE
    /\ UNCHANGED <<operation, barred, sealed, placed>>

Seal ==
    /\ ~sealed
    /\ operation = "Remote" \/ (operation = "Local" /\ rested)
    /\ barred \/ Mutation = "SealFirst"
    /\ sealed' = TRUE
    /\ UNCHANGED <<operation, barred, rested, placed>>

Place ==
    /\ ~placed
    /\ IF operation = "Reopen" THEN barred \/ Mutation = "ReopenWithoutIntent" ELSE sealed
    /\ placed' = TRUE
    /\ UNCHANGED <<operation, barred, rested, sealed>>

Next == BarEpoch \/ Rest \/ Seal \/ Place
Spec == Init /\ [][Next]_vars

IntentPrecedesRest == operation = "Local" /\ rested => barred
IntentPrecedesSeal == sealed => barred
IntentPrecedesPlace == placed => barred
WitnessNeverBars == operation = "Witness" => ~barred

=======================================================================

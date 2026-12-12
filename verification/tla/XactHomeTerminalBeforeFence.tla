------------------- MODULE XactHomeTerminalBeforeFence -------------------
CONSTANT Mutation
VARIABLES slot, barrier, sealed, terminal, placed
vars == <<slot, barrier, sealed, terminal, placed>>

Init ==
    /\ slot \in {"Empty", "Commit", "Refuse", "Trimmed"}
    /\ barrier = FALSE
    /\ sealed = FALSE
    /\ terminal = "Pending"
    /\ placed = FALSE

PublishIntent ==
    /\ ~barrier
    /\ barrier' = TRUE
    /\ UNCHANGED <<slot, sealed, terminal, placed>>

Seal ==
    /\ barrier
    /\ ~sealed
    /\ sealed' = TRUE
    /\ UNCHANGED <<slot, barrier, terminal, placed>>

Resolve ==
    /\ terminal = "Pending"
    /\ (sealed \/ Mutation = "VoidBeforeSeal")
    /\ (slot # "Trimmed" \/ Mutation = "VoidFromTrim")
    /\ terminal' = IF slot \in {"Empty", "Trimmed"} \/ Mutation = "IgnoreDecision"
                    THEN "Void" ELSE slot
    /\ UNCHANGED <<slot, barrier, sealed, placed>>

Place ==
    /\ sealed
    /\ ~placed
    /\ (terminal # "Pending" \/ Mutation = "FenceBeforeHomeTerminal")
    /\ placed' = TRUE
    /\ UNCHANGED <<slot, barrier, sealed, terminal>>

Next == PublishIntent \/ Seal \/ Resolve \/ Place
Spec == Init /\ [][Next]_vars

TerminalRequiresSeal == terminal # "Pending" => sealed
NoVoidFromTrim == slot = "Trimmed" => terminal = "Pending"
NoVoidOverDecision == slot \in {"Commit", "Refuse"} => terminal \in {"Pending", slot}
TerminalBeforePlace == placed => terminal # "Pending"
==========================================================================

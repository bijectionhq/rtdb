------------------- MODULE XactCondemnedSlots -------------------
CONSTANT Mutation
VARIABLES aboveCut, declared, held, release, undone, readable, wroteVoid
vars == <<aboveCut, declared, held, release, undone, readable, wroteVoid>>

Init ==
    /\ aboveCut \in BOOLEAN
    /\ ~declared
    /\ held \in {"Unstarted", "InFlight", "Durable"}
    /\ release = "None"
    /\ ~undone
    /\ ~readable
    /\ ~wroteVoid

Declare ==
    /\ ~declared
    /\ declared' = TRUE
    /\ UNCHANGED <<aboveCut, held, release, undone, readable, wroteVoid>>

SettleAppend ==
    /\ held = "InFlight"
    /\ held' \in {"Unstarted", "Durable"}
    /\ UNCHANGED <<aboveCut, declared, release, undone, readable, wroteVoid>>

Release ==
    /\ declared
    /\ (aboveCut \/ Mutation = "ReleaseKept")
    /\ release = "None"
    /\ (held # "InFlight" \/ Mutation = "ReleaseInFlight")
    /\ release' = IF held = "Durable" THEN "Terminal" ELSE "Both"
    /\ wroteVoid' = (Mutation = "VoidCondemned")
    /\ UNCHANGED <<aboveCut, declared, held, undone, readable>>

Restore ==
    /\ release # "None"
    /\ ~undone
    /\ undone' = TRUE
    /\ UNCHANGED <<aboveCut, declared, held, release, readable, wroteVoid>>

Read ==
    /\ release # "None"
    /\ (held # "Durable" \/ undone \/ Mutation = "ReadBeforeUndo")
    /\ readable' = TRUE
    /\ UNCHANGED <<aboveCut, declared, held, release, undone, wroteVoid>>

Next == Declare \/ SettleAppend \/ Release \/ Restore \/ Read
Spec == Init /\ [][Next]_vars

KeepThroughCut == ~aboveCut => release = "None"
NoReleaseWhileAppending == held = "InFlight" => release = "None"
KeepHeldReadGate == readable /\ held = "Durable" => undone
NoVoidForCondemned == ~wroteVoid
==================================================================

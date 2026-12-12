--------------------------- MODULE XactCutoverReadOpen ------------------------
EXTENDS Integers
CONSTANT Mutation
VARIABLES mode, phase, marker, kindless, selected, replayed
vars == <<mode, phase, marker, kindless, selected, replayed>>

Init ==
    /\ mode \in {"Latest", "Recorded", "Sealed", "EndedSuffix", "Writable"}
    /\ phase = "Unopened"
    /\ marker \in BOOLEAN
    /\ kindless \in BOOLEAN
    /\ marker => ~kindless
    /\ selected = 0
    /\ replayed = 0

Select ==
    /\ phase = "Unopened"
    /\ phase' = "Selected"
    /\ selected' = 1
    /\ UNCHANGED <<mode, marker, kindless, replayed>>

Scan ==
    /\ phase = "Selected"
    /\ phase' = IF kindless THEN "Refused" ELSE "Checked"
    /\ UNCHANGED <<mode, marker, kindless, selected, replayed>>

Replay ==
    /\ selected > 0
    /\ (phase = "Checked" \/ (marker /\ phase = "Selected")
        \/ (Mutation = "SkipSealed" /\ mode = "Sealed" /\ phase = "Selected"))
    /\ (Mutation # "RequireMarkerForRead" \/ mode = "Writable" \/ marker)
    /\ phase' = "Opened"
    /\ replayed' = IF Mutation = "ReplayBeyondScan" THEN selected + 1 ELSE selected
    /\ UNCHANGED <<mode, marker, kindless, selected>>

Spec == Init /\ [][Select \/ Scan \/ Replay]_vars
LegacyRefusesAdmission == phase = "Opened" => ~kindless
ReplayUsesAdmittedEnd == phase = "Opened" => replayed = selected
CleanReadCanOpen == (phase = "Checked" /\ mode # "Writable") => ENABLED Replay
=============================================================================

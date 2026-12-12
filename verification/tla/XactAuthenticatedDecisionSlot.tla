------------------- MODULE XactAuthenticatedDecisionSlot -------------------
EXTENDS Integers

CONSTANT Mutation
VARIABLES stream, originalEpoch, exactSlot, floorAtSlot, xact, result
vars == <<stream, originalEpoch, exactSlot, floorAtSlot, xact, result>>

Init ==
    /\ stream \in {"Coordinator", "Other", "Control"}
    /\ originalEpoch \in BOOLEAN
    /\ exactSlot \in BOOLEAN
    /\ floorAtSlot \in BOOLEAN
    /\ xact \in BOOLEAN
    /\ result = "Pending"

OpenSlot ==
    /\ result = "Pending"
    /\ result' =
        IF floorAtSlot /\ Mutation # "IgnoreTrim" THEN "Trimmed"
        ELSE IF (stream = "Coordinator" \/ Mutation = "UseOtherStream") /\ exactSlot
             THEN IF (originalEpoch \/ Mutation = "UseOtherEpoch") /\ xact
                  THEN "Present" ELSE "Invalid"
             ELSE "Absent"
    /\ UNCHANGED <<stream, originalEpoch, exactSlot, floorAtSlot, xact>>

Spec == Init /\ [][OpenSlot]_vars

SlotOpeningAuthenticatesCoordinator ==
    result = "Present" => (stream = "Coordinator" /\ originalEpoch /\ exactSlot /\ xact)

SlotTruncationIsNotAbsence ==
    floorAtSlot /\ result # "Pending" => result = "Trimmed"
=============================================================================

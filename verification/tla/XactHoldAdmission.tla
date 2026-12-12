----------------------------- MODULE XactHoldAdmission -----------------------------
CONSTANT Mutation
VARIABLES currentHome, currentSeat, phase, decided, result
vars == <<currentHome, currentSeat, phase, decided, result>>

Init ==
    /\ currentHome \in BOOLEAN
    /\ currentSeat \in BOOLEAN
    /\ phase \in {"Unstarted", "Appending", "Durable", "Earlier"}
    /\ decided \in BOOLEAN
    /\ result = "Pending"

Admit ==
    /\ result = "Pending"
    /\ result' =
        CASE ~currentHome /\ Mutation # "OldHomeAccepts" -> "Refuse"
          [] phase = "Durable" \/ (phase = "Appending" /\ Mutation = "AckBeforeHeld") -> "Ack"
          [] ~currentSeat /\ Mutation # "OldSeatAppends" -> "Refuse"
          [] phase = "Appending" /\ Mutation # "ReleaseStarted" -> "Wait"
          [] decided -> "Release"
          [] phase = "Earlier" -> "Wait"
          [] OTHER -> "Append"
    /\ UNCHANGED <<currentHome, currentSeat, phase, decided>>

Spec == Init /\ [][Admit]_vars
AckNeedsHeld == result = "Ack" => currentHome /\ phase = "Durable"
OnlyCurrentSeatAppends == result = "Append" => currentHome /\ currentSeat /\ phase = "Unstarted"
ReleaseNeedsUntouchedHold ==
    result = "Release" => currentHome /\ currentSeat /\ decided /\ phase \in {"Unstarted", "Earlier"}
=============================================================================

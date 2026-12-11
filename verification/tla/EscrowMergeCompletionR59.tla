----------------------- MODULE EscrowMergeCompletionR59 -----------------------
EXTENDS Integers

CONSTANT AnswerAtPlace

VARIABLES durableStage, cachedStage, answered
vars == <<durableStage, cachedStage, answered>>

Place == 1
Adopted == 2
Folded == 3
Retired == 4

Init ==
    /\ durableStage = 0
    /\ cachedStage = 0
    /\ answered = FALSE

Advance ==
    /\ durableStage < Retired
    /\ durableStage' = durableStage + 1
    /\ cachedStage' = durableStage'
    /\ UNCHANGED answered

Restart ==
    /\ cachedStage' = 0
    /\ UNCHANGED <<durableStage, answered>>

Answer ==
    /\ durableStage >= (IF AnswerAtPlace THEN Place ELSE Retired)
    /\ answered' = TRUE
    /\ UNCHANGED <<durableStage, cachedStage>>

CompletedReply == answered => durableStage >= Retired
Next == Advance \/ Restart \/ Answer
Spec == Init /\ [][Next]_vars

===============================================================================

----------------------- MODULE EscrowMergeCompletionR59 -----------------------
EXTENDS Integers

CONSTANTS AnswerAtPlace, FoldBeforeAdoption, SpendAfterPlace

VARIABLES durableStage, cachedStage, answered, giver, home, free, spentAfterPlace
vars == <<durableStage, cachedStage, answered, giver, home, free, spentAfterPlace>>

Place == 1
Adopted == 2
Folded == 3
Retired == 4

Init ==
    /\ durableStage = 0
    /\ cachedStage = 0
    /\ answered = FALSE
    /\ giver = 3
    /\ home = 1
    /\ free = 2
    /\ spentAfterPlace = FALSE

Advance ==
    /\ durableStage < Retired
    /\ durableStage' = durableStage + 1
    /\ cachedStage' = durableStage'
    /\ UNCHANGED <<answered, spentAfterPlace>>
    /\ IF durableStage = Adopted
       THEN /\ giver' = 0 /\ home' = home + 2 /\ free' = free + 1
       ELSE UNCHANGED <<giver, home, free>>

EarlyFold ==
    /\ FoldBeforeAdoption
    /\ durableStage = Place
    /\ giver > 0
    /\ giver' = 0
    /\ home' = home + 2
    /\ free' = free + 1
    /\ UNCHANGED <<durableStage, cachedStage, answered, spentAfterPlace>>

GiverSpend ==
    /\ SpendAfterPlace
    /\ durableStage = Place
    /\ giver > 0
    /\ spentAfterPlace' = TRUE
    /\ UNCHANGED <<durableStage, cachedStage, answered, giver, home, free>>

Restart ==
    /\ cachedStage' = 0
    /\ UNCHANGED <<durableStage, answered, giver, home, free, spentAfterPlace>>

Answer ==
    /\ durableStage >= (IF AnswerAtPlace THEN Place ELSE Retired)
    /\ answered' = TRUE
    /\ UNCHANGED <<durableStage, cachedStage, giver, home, free, spentAfterPlace>>

CompletedReply == answered => durableStage >= Retired
Conserved == giver + home + free = 6
FoldAfterAdoption == giver = 0 => durableStage >= Adopted
GiverQuiescent == ~spentAfterPlace
Next == Advance \/ Restart \/ Answer \/ EarlyFold \/ GiverSpend
Spec == Init /\ [][Next]_vars

===============================================================================

------------------------------ MODULE ScopedXactCutoverDebt ------------------------------
CONSTANT Mutation
VARIABLES rooted, coveredGrant, suffixGrant, suffixCovered, masked, decision, result

vars == <<rooted, coveredGrant, suffixGrant, suffixCovered, masked, decision, result>>

Init ==
    /\ rooted \in BOOLEAN
    /\ coveredGrant \in BOOLEAN
    /\ suffixGrant \in BOOLEAN
    /\ suffixCovered \in BOOLEAN
    /\ masked \in BOOLEAN
    /\ decision \in BOOLEAN
    /\ result = "Pending"

Scan ==
    /\ result = "Pending"
    /\ LET owes ==
               \/ rooted /\ Mutation # "IgnoreCheckpoint"
               \/ suffixGrant /\ Mutation # "IgnoreSuffix"
               \/ coveredGrant /\ Mutation = "ReplayCovered"
       IN result' =
           IF (suffixCovered \/ Mutation = "SkipMissingSuffix")
               /\ (~owes \/ masked \/ decision)
           THEN "Admitted" ELSE "Refused"
    /\ UNCHANGED <<rooted, coveredGrant, suffixGrant, suffixCovered, masked, decision>>

Spec == Init /\ [][Scan]_vars

NoUnresolvedScopedDebt == result = "Admitted" /\ (rooted \/ suffixGrant) /\ ~masked => decision
CutoverRequiresCoveredSuffix == result = "Admitted" => suffixCovered
NoResurrectedScopedDebt == suffixCovered /\ ~rooted /\ ~suffixGrant => result # "Refused"
=============================================================================

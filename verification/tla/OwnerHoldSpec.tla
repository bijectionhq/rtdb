------------------------------- MODULE OwnerHoldSpec ---------------------------
CONSTANT Mutation
VARIABLES localSpec, decisionSpec, recovered, installed
vars == <<localSpec, decisionSpec, recovered, installed>>

Init == /\ ~localSpec /\ ~decisionSpec /\ ~recovered /\ ~installed
Hold == /\ ~localSpec /\ ~installed
        /\ localSpec' = Mutation # "DropSpec"
        /\ installed' = TRUE
        /\ UNCHANGED <<decisionSpec, recovered>>
Decide == /\ installed /\ ~decisionSpec /\ decisionSpec' = TRUE
          /\ UNCHANGED <<localSpec, recovered, installed>>
Recover == /\ installed /\ ~recovered
           /\ (IF Mutation = "CoordinatorOnly" THEN decisionSpec ELSE localSpec)
           /\ recovered' = TRUE
           /\ UNCHANGED <<localSpec, decisionSpec, installed>>
Spec == Init /\ [][Hold \/ Decide \/ Recover]_vars
HeldHasSpec == installed => localSpec
CanRecoverBeforeDecision == installed /\ ~recovered /\ ~decisionSpec => ENABLED Recover
=============================================================================

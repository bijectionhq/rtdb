------------------------------- MODULE OwnerHoldSpec ---------------------------
EXTENDS Naturals
CONSTANT Mutation
VARIABLES localSpec, decisionSpec, recovered, installed, pinnedAt, floor
vars == <<localSpec, decisionSpec, recovered, installed, pinnedAt, floor>>
Cut == 4

Init == /\ ~localSpec /\ ~decisionSpec /\ ~recovered /\ ~installed /\ pinnedAt = 0 /\ floor = Cut
Hold == /\ ~localSpec /\ ~installed
        /\ localSpec' = Mutation # "DropSpec"
        /\ installed' = TRUE
        /\ UNCHANGED <<decisionSpec, recovered, pinnedAt, floor>>
Decide == /\ installed /\ ~decisionSpec /\ decisionSpec' = TRUE
          /\ UNCHANGED <<localSpec, recovered, installed, pinnedAt, floor>>
Recover == /\ installed /\ ~recovered
           /\ (IF Mutation = "CoordinatorOnly" THEN decisionSpec ELSE localSpec)
           /\ recovered' = TRUE
           /\ pinnedAt' = IF Mutation = "WrongCut" THEN Cut + 1 ELSE Cut
           /\ UNCHANGED <<localSpec, decisionSpec, installed, floor>>
Trim == /\ installed /\ floor = Cut
        /\ ((~recovered /\ Mutation = "EarlyTrim") \/ (recovered /\ pinnedAt > Cut))
        /\ floor' = Cut + 1
        /\ UNCHANGED <<localSpec, decisionSpec, recovered, installed, pinnedAt>>
Spec == Init /\ [][Hold \/ Decide \/ Recover \/ Trim]_vars
HeldHasSpec == installed => localSpec
CanRecoverBeforeDecision == installed /\ ~recovered /\ ~decisionSpec => ENABLED Recover
RecoveryPreservesCut == installed => floor <= Cut
=============================================================================

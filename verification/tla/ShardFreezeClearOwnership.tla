---------------------------- MODULE ShardFreezeClearOwnership ----------------------------

CONSTANTS SkipAdoptionArm, SkipOpenArm, RequirePeers

VARIABLES frozen, moved, adopted, serving, clearDue, peers, scoped
vars == <<frozen, moved, adopted, serving, clearDue, peers, scoped>>

Init ==
    /\ frozen
    /\ ~moved
    /\ ~adopted
    /\ serving
    /\ clearDue
    /\ peers
    /\ scoped

Place ==
    /\ ~moved
    /\ frozen
    /\ moved'
    /\ ~serving'
    /\ ~clearDue'
    /\ UNCHANGED <<frozen, adopted, peers, scoped>>

Adopt ==
    /\ moved
    /\ ~adopted
    /\ adopted'
    /\ serving'
    /\ clearDue' = (frozen /\ ~SkipAdoptionArm)
    /\ UNCHANGED <<frozen, moved, peers, scoped>>

LoseSeatAndDue ==
    /\ adopted
    /\ serving
    /\ ~serving'
    /\ ~clearDue'
    /\ UNCHANGED <<frozen, moved, adopted, peers, scoped>>

Open ==
    /\ adopted
    /\ ~serving
    /\ serving'
    /\ clearDue' = (frozen /\ ~SkipOpenArm)
    /\ UNCHANGED <<frozen, moved, adopted, peers, scoped>>

ClearAfterX8 ==
    /\ serving
    /\ clearDue
    /\ frozen
    /\ ~frozen'
    /\ ~clearDue'
    /\ UNCHANGED <<moved, adopted, serving, peers, scoped>>

MergeBack ==
    /\ adopted
    /\ serving
    /\ peers
    /\ ~peers'
    /\ scoped' = ~RequirePeers
    /\ UNCHANGED <<frozen, moved, adopted, serving, clearDue>>

Next == Place \/ Adopt \/ LoseSeatAndDue \/ Open \/ ClearAfterX8 \/ MergeBack
Spec == Init /\ [][Next]_vars

ClearArmedAtServingOwner == serving /\ frozen => clearDue
MergeBackStaysScoped == ~peers => scoped

==========================================================================================

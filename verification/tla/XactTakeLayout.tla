--------------------------- MODULE XactTakeLayout ---------------------------
EXTENDS Integers, FiniteSets

CONSTANT Mutation
VARIABLES coordinator, holders, epochs, joinedCount, first, layout
vars == <<coordinator, holders, epochs, joinedCount, first, layout>>

Owners == 0..2
Rank(owners, owner) == Cardinality({p \in owners : p < owner})

Init ==
    /\ coordinator \in Owners
    /\ holders \in SUBSET (Owners \ {coordinator})
    /\ epochs \in [Owners -> 1..2]
    /\ joinedCount \in 0..2
    /\ first \in 1..2
    /\ layout = "Unplanned"

Plan ==
    /\ layout = "Unplanned"
    /\ LET seats == IF Mutation = "CoordinatorHasSlots" THEN holders \cup {coordinator} ELSE holders
           startJoined == first + Cardinality(seats)
           v == startJoined + joinedCount
           decision == v + 1
           gap == IF Mutation = "GapBeforeTerminal" THEN 1 ELSE 0
       IN layout' = [held |-> [p \in seats |-> first + Rank(seats, p)],
                     joined |-> startJoined..(v - 1),
                     version |-> v,
                     decision |-> decision,
                     epoch |-> [p \in seats |-> IF Mutation = "CoordinatorEpochForHolder" THEN epochs[coordinator] ELSE epochs[p]],
                     terminal |-> [p \in seats |-> decision + 1 + Rank(seats, p) + gap]]
    /\ UNCHANGED <<coordinator, holders, epochs, joinedCount, first>>

Spec == Init /\ [][Plan]_vars

OnlyHoldersHaveOrderedSlots ==
    IF layout = "Unplanned" THEN TRUE ELSE
        /\ DOMAIN layout.held = holders
        /\ DOMAIN layout.terminal = holders
        /\ \A p \in holders :
            /\ layout.held[p] < layout.version
            /\ layout.terminal[p] > layout.decision

OneContiguousTake ==
    IF layout = "Unplanned" THEN TRUE ELSE
        /\ layout.version = first + Cardinality(holders) + joinedCount
        /\ layout.decision = layout.version + 1
        /\ layout.joined = (first + Cardinality(holders))..(layout.version - 1)
        /\ \A p \in holders :
            /\ layout.held[p] = first + Rank(holders, p)
            /\ layout.terminal[p] = layout.decision + 1 + Rank(holders, p)

HolderSlotsBelongToTheirSeats ==
    IF layout = "Unplanned" THEN TRUE ELSE
        \A p \in holders : layout.epoch[p] = epochs[p]
=============================================================================

----------------------------- MODULE GlobalExpectR94 ----------------------------
EXTENDS Integers

CONSTANT Mutant
VARIABLES home, owner, accepted
vars == <<home, owner, accepted>>

Init ==
    /\ home = 1
    /\ owner = 1
    /\ accepted = TRUE

SetGlobal ==
    /\ home < 3
    /\ home' = home + 1
    /\ UNCHANGED <<owner, accepted>>

FoldGlobal ==
    /\ owner' = home
    /\ UNCHANGED <<home, accepted>>

Decide ==
    /\ owner = home \/ Mutant = "GrantPastGlobal"
    /\ \E expected \in 1..3 :
        /\ owner = expected \/ Mutant = "IgnoreExpectation"
        /\ accepted' = expected = home
    /\ UNCHANGED <<home, owner>>

Next == SetGlobal \/ FoldGlobal \/ Decide
Spec == Init /\ [][Next]_vars
R94 == accepted

===============================================================================

------------------------------ MODULE SpanAdmission ----------------------------
EXTENDS Naturals
CONSTANT Mutation
VARIABLES turns, coverage, tookWithoutCoverage
vars == <<turns, coverage, tookWithoutCoverage>>
Principals == {"A", "B"}

Init ==
    /\ turns = [p \in Principals |-> 0]
    /\ coverage \in BOOLEAN
    /\ ~tookWithoutCoverage

Admit(p) ==
    /\ (turns[p] = 0 \/ Mutation = "DuplicatePrincipal")
    /\ (Mutation # "GlobalCap" \/ \A q \in Principals : turns[q] = 0)
    /\ turns' = [turns EXCEPT ![p] = @ + 1]
    /\ UNCHANGED <<coverage, tookWithoutCoverage>>

Take(p) ==
    /\ turns[p] > 0
    /\ (coverage \/ Mutation = "IgnoreCoverage")
    /\ tookWithoutCoverage' = tookWithoutCoverage \/ ~coverage
    /\ UNCHANGED <<turns, coverage>>

Decide(p) ==
    /\ turns[p] > 0
    /\ turns' = [turns EXCEPT ![p] = 0]
    /\ UNCHANGED <<coverage, tookWithoutCoverage>>

Spec == Init /\ [][\E p \in Principals : Admit(p) \/ Take(p) \/ Decide(p)]_vars
OneTurnPerPrincipal == \A p \in Principals : turns[p] <= 1
IndependentPrincipals == \A p \in Principals : turns[p] = 0 => ENABLED Admit(p)
RequiresCoverage == ~tookWithoutCoverage
=============================================================================

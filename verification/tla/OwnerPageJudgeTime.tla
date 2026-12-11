----------------------------- MODULE OwnerPageJudgeTime -----------------------------
EXTENDS Integers

CONSTANT SkipOwnerTimeCheck

NoTime == -1
Times == NoTime..2
VARIABLES sealedMark, sealedHome, sealedOwner, verified
vars == <<sealedMark, sealedHome, sealedOwner, verified>>

Init ==
    /\ sealedMark \in Times
    /\ sealedHome \in Times
    /\ sealedOwner \in Times
    /\ verified = FALSE

Consistent == sealedMark = NoTime \/ (sealedMark >= sealedHome /\ sealedMark >= sealedOwner)

Verify ==
    /\ ~verified
    /\ SkipOwnerTimeCheck \/ Consistent
    /\ verified' = TRUE
    /\ UNCHANGED <<sealedMark, sealedHome, sealedOwner>>

Spec == Init /\ [][Verify]_vars
SealedOwnerTimesCovered == verified => Consistent

=============================================================================

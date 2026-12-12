------------------------------ MODULE OwnerArchiveSources ------------------------------
EXTENDS Integers

CONSTANTS AllowWriterSource, AllowEpoch, AllowOwedMark, AllowForeignCell

VARIABLES writerSource, epoch, sealed, owed, judgeTop, inScope, served, through, sent
vars == <<writerSource, epoch, sealed, owed, judgeTop, inScope, served, through, sent>>

Init ==
    /\ writerSource \in BOOLEAN
    /\ epoch \in BOOLEAN
    /\ judgeTop = 3
    /\ sealed \in 1..judgeTop
    /\ owed \in 1..judgeTop
    /\ inScope \in BOOLEAN
    /\ served = FALSE
    /\ through = 0
    /\ sent = FALSE

Serve ==
    /\ ~served
    /\ (~writerSource \/ AllowWriterSource)
    /\ (~epoch \/ AllowEpoch)
    /\ served' = TRUE
    /\ through' = IF owed <= sealed \/ AllowOwedMark THEN judgeTop ELSE sealed
    /\ sent' = inScope \/ AllowForeignCell
    /\ UNCHANGED <<writerSource, epoch, sealed, owed, judgeTop, inScope>>

Spec == Init /\ [][Serve]_vars

ArchiveUsesSealedSource == served => ~writerSource
ArchiveHasNoWriterEpoch == served => ~epoch
OwnerCutIsProven == served => through <= (IF owed <= sealed THEN judgeTop ELSE sealed)
EventsStayInScope == sent => inScope

=============================================================================

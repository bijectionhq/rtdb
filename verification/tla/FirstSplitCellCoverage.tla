------------------------ MODULE FirstSplitCellCoverage -----------------------
EXTENDS TLC

CONSTANTS IgnoreMovedCoverage, ReadHeldByOwnCell, SkipHomeCopy
VARIABLES covered, registrations, parts, placed, erased, copiedHome

vars == <<covered, registrations, parts, placed, erased, copiedHome>>
Cells == {"moving", "remaining"}

Init ==
    /\ covered = {}
    /\ registrations = {}
    /\ parts = FALSE
    /\ placed = FALSE
    /\ erased = FALSE
    /\ copiedHome = FALSE

StagePass ==
    /\ ~parts
    /\ parts' = TRUE
    /\ UNCHANGED <<covered, registrations, placed, erased, copiedHome>>

Scan(cell) ==
    /\ cell \notin covered
    /\ covered' = covered \cup {cell}
    /\ registrations' = registrations \cup (
        IF cell = (IF ReadHeldByOwnCell THEN "remaining" ELSE "moving")
        THEN {"held-copy"} ELSE {})
    /\ UNCHANGED <<parts, placed, erased, copiedHome>>

Place ==
    /\ ~placed
    /\ parts
    /\ (IgnoreMovedCoverage \/ "moving" \in covered)
    /\ placed' = TRUE
    /\ UNCHANGED <<covered, registrations, parts, erased, copiedHome>>

Erase ==
    /\ placed
    /\ covered # Cells
    /\ ~erased
    /\ erased' = TRUE
    /\ copiedHome' = ~SkipHomeCopy
    /\ UNCHANGED <<covered, registrations, parts, placed>>

Next == StagePass \/ (\E cell \in Cells : Scan(cell)) \/ Place \/ Erase
Spec == Init /\ [][Next]_vars

MovedCellsCovered == placed => ("moving" \in covered /\ parts)
HeldCopiesFollowSource == "moving" \in covered => "held-copy" \in registrations
IncompleteCoverageCopiesHome == erased => copiedHome

=============================================================================

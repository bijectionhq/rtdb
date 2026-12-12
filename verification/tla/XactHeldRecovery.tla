-------------------------- MODULE XactHeldRecovery --------------------------
EXTENDS Integers

CONSTANT Mutation
VARIABLES terminal, terminalMatches, vUndone, hUndone, hasLaterFrame, outstanding
vars == <<terminal, terminalMatches, vUndone, hUndone, hasLaterFrame, outstanding>>

Init ==
    /\ terminal \in {"Missing", "Early", "OnSlot", "Successor"}
    /\ terminalMatches \in BOOLEAN
    /\ vUndone \in BOOLEAN
    /\ hUndone \in BOOLEAN
    /\ hasLaterFrame \in BOOLEAN
    /\ outstanding = "Pending"

SettledByTerminal == terminalMatches /\ terminal \in {"OnSlot", "Successor"}
Recover ==
    /\ outstanding = "Pending"
    /\ LET matching == terminalMatches \/ Mutation = "AcceptOtherTerminal"
           atSlot == terminal \in {"OnSlot", "Successor"}
           undone == IF Mutation = "UndoByHeldSlot" THEN hUndone ELSE vUndone
           frontier == hasLaterFrame /\ Mutation = "AcceptLaterFrontier"
       IN outstanding' = ~(undone \/ (matching /\ atSlot) \/ frontier)
    /\ UNCHANGED <<terminal, terminalMatches, vUndone, hUndone, hasLaterFrame>>

Spec == Init /\ [][Recover]_vars
OnlyTransactionEvidenceSettlesRecoveredHeld ==
    outstanding = FALSE => vUndone \/ SettledByTerminal
TerminalOrUndoSettles ==
    (outstanding # "Pending" /\ (vUndone \/ SettledByTerminal)) => outstanding = FALSE
=============================================================================

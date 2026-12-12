------------------------------ MODULE XactHolderSettlement ------------------------------
EXTENDS Naturals
CONSTANT Mutation
VARIABLES head, root, merge, undone, complete, slot, held, phase, settled, participantTrim,
          reportedThrough, homeDebt, coordinatorTrim

vars == <<head, root, merge, undone, complete, slot, held, phase, settled, participantTrim,
          reportedThrough, homeDebt, coordinatorTrim>>
HeldAt == 3
V == 4
TerminalAt == 6

Init ==
    /\ head \in {0, V, TerminalAt}
    /\ root \in {0, HeldAt - 1, HeldAt}
    /\ merge \in {0, TerminalAt, TerminalAt + 1}
    /\ undone \in BOOLEAN
    /\ complete \in BOOLEAN
    /\ slot \in {"Vacant", "Framed", "Unreadable"}
    /\ held \in BOOLEAN
    /\ phase = "Start"
    /\ settled = FALSE
    /\ participantTrim = FALSE
    /\ reportedThrough \in {0, V, TerminalAt}
    /\ homeDebt \in BOOLEAN
    /\ coordinatorTrim = FALSE

Durable == undone \/ head >= TerminalAt \/ root >= HeldAt \/ merge > TerminalAt
HomeReported == reportedThrough > V /\ ~homeDebt

Check ==
    /\ phase = "Start"
    /\ settled' = Durable \/ (Mutation = "HeadAtV" /\ head >= V)
                   \/ (Mutation = "VacancyBeforeCompleteness" /\ slot = "Vacant")
    /\ phase' = IF settled' \/ ~complete THEN "Checked" ELSE "Complete"
    /\ UNCHANGED <<head, root, merge, undone, complete, slot, held, participantTrim,
                   reportedThrough, homeDebt, coordinatorTrim>>

ReadSlot ==
    /\ phase = "Complete"
    /\ settled' = (slot = "Vacant")
    /\ phase' = "Checked"
    /\ UNCHANGED <<head, root, merge, undone, complete, slot, held, participantTrim,
                   reportedThrough, homeDebt, coordinatorTrim>>

CheckTrim ==
    /\ phase = "Checked"
    /\ participantTrim' = ~held \/ root < HeldAt \/ (Mutation = "TrimHeldFrontier" /\ root = HeldAt)
    /\ coordinatorTrim' = settled /\ (HomeReported \/ Mutation = "TrimOnTerminalsAlone")
    /\ phase' = "Done"
    /\ UNCHANGED <<head, root, merge, undone, complete, slot, held, settled, reportedThrough, homeDebt>>

Spec == Init /\ [][Check \/ ReadSlot \/ CheckTrim]_vars

TrimOnlySettled == settled => Durable \/ (complete /\ slot = "Vacant")
KeepUnsettledHeld == held /\ participantTrim => root < HeldAt
TrimRequiresDurableHomeSettlement == coordinatorTrim => settled /\ HomeReported
=============================================================================

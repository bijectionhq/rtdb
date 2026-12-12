------------------------------ MODULE ScopedEraseWriterYield ------------------------------
EXTENDS Naturals
CONSTANT Bug
VARIABLES phase, callers, sequence, delivered, requested, retained, blocked
vars == <<phase, callers, sequence, delivered, requested, retained, blocked>>

Init ==
    /\ phase = "start" /\ callers = 2
    /\ sequence = 1 /\ delivered = 1
    /\ ~requested /\ ~retained /\ ~blocked

Park ==
    /\ phase = "start"
    /\ phase' = "park"
    /\ blocked' = (Bug = "HoldWriter")
    /\ UNCHANGED <<callers, sequence, delivered, requested, retained>>

Resequence ==
    /\ phase = "park" /\ sequence = 1
    /\ sequence' = 2
    /\ UNCHANGED <<phase, callers, delivered, requested, retained, blocked>>

IndependentWrite ==
    /\ phase = "park" /\ ~blocked /\ ~requested
    /\ requested'
    /\ UNCHANGED <<phase, callers, sequence, delivered, retained, blocked>>

Cancel ==
    /\ phase = "park" /\ callers > 0
    /\ callers' = callers - 1
    /\ phase' = IF callers = 1 \/ Bug = "IgnoreJoiner" THEN "cancelled" ELSE phase
    /\ retained' = (phase' = "cancelled" /\ (Bug = "KeepTicket" \/ (Bug = "ExactSequence" /\ sequence # delivered)))
    /\ UNCHANGED <<sequence, delivered, requested, blocked>>

Next == Park \/ Resequence \/ IndependentWrite \/ Cancel
Spec == Init /\ [][Next]_vars

ParkYieldsWriter == phase = "park" => ~blocked
CancelReleasesReservation == phase = "cancelled" => ~retained
RemainingCallerKeepsRun == phase = "cancelled" => callers = 0
============================================================================================

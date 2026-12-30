--------------------------- MODULE ServedTurn ---------------------------
\* RTDB.Log.Served.Turn. One local writer, up to three journal rows.
\* A settlement may yield between rows while retaining the same mutex.
EXTENDS Naturals, Sequences
VARIABLES phase, ready, journal, applied, plan
vars == <<phase, ready, journal, applied, plan>>

Init ==
  /\ phase = "idle" /\ ready = FALSE
  /\ journal = <<>> /\ applied = <<>> /\ plan = <<>>

Acquire ==
  /\ phase = "idle"
  /\ phase' \in (IF ready THEN {"claim", "settle"} ELSE {"recover"})
  /\ plan' = journal
  /\ UNCHANGED <<ready, journal, applied>>

Recover ==
  /\ phase = "recover"
  /\ phase' = "idle" /\ ready' = TRUE /\ applied' = journal
  /\ UNCHANGED <<journal, plan>>

\* Failed recovery, no row needed, tail_end failure, or end of pass.
Release ==
  /\ phase \in {"recover", "claim", "settle"}
  /\ phase' = "idle"
  /\ UNCHANGED <<ready, journal, applied, plan>>

Take ==
  /\ phase \in {"claim", "settle"} /\ Len(journal) < 3
  /\ phase' = IF phase = "claim" THEN "sendingClaim" ELSE "sendingSettlement"
  /\ ready' = FALSE
  /\ UNCHANGED <<journal, applied, plan>>

Row == IF phase = "sendingClaim" THEN "claim" ELSE "settle"

Commit ==
  /\ phase \in {"sendingClaim", "sendingSettlement"}
  /\ journal' = Append(journal, Row)
  /\ applied' = Append(applied, Row) /\ ready' = TRUE
  /\ phase' = IF phase = "sendingClaim" THEN "idle" ELSE "settle"
  /\ UNCHANGED plan

Interrupt ==
  /\ phase \in {"sendingClaim", "sendingSettlement"}
  /\ journal' \in {journal, Append(journal, Row)}
  /\ phase' = "idle"
  /\ UNCHANGED <<ready, applied, plan>>

Next == Acquire \/ Recover \/ Release \/ Take \/ Commit \/ Interrupt
Spec == Init /\ [][Next]_vars

Replay ==
  /\ (ready => applied = journal)
  /\ (phase \in {"claim", "settle"} => ready)
  /\ (phase \in {"recover", "sendingClaim", "sendingSettlement"} => ~ready)
  /\ applied = SubSeq(journal, 1, Len(applied))
  /\ Len(journal) <= Len(applied) + 1

Order ==
  /\ (phase \in {"claim", "sendingClaim"} => journal = plan)
  /\ (phase \in {"settle", "sendingSettlement"} =>
        /\ SubSeq(journal, 1, Len(plan)) = plan
        /\ \A i \in (Len(plan)+1)..Len(journal) : journal[i] = "settle")
=========================================================================

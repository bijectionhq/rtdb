------------------------------- MODULE Passes -------------------------------
\* One pass at a time over work that falls due: rtdb_effects::actor::passes.
\* PassesTransitions is written by the step that ships (rust/crates/effects/src/actor/passes.rs).
EXTENDS Naturals, PassesTransitions

CONSTANT Defect
\* owed: something was reported since the last pass started.
VARIABLES core, running, owed

vars == <<core, running, owed>>
Drive == INSTANCE ActorDrive
Ending == core \in {"stopping", "stopped"}

Init == Drive!Init /\ owed = FALSE

\* A pass takes up everything that was reported before it starts.
Due == Drive!Arrive("due") /\ owed' = (running'["pass"] = running["pass"])

Finish == Drive!Answer("pass", "ended") /\ owed' = (owed /\ running'["pass"] = 0)

Stop == Drive!Arrive("stop") /\ UNCHANGED owed

\* Control: a report during a pass does not reach the core.
Lose ==
  /\ Defect = "loses-a-report"
  /\ running["pass"] > 0
  /\ owed' = TRUE
  /\ UNCHANGED <<core, running>>

\* Control: a report during a pass starts another beside it.
StartBeside ==
  /\ Defect = "starts-beside"
  /\ running["pass"] > 0
  /\ running' = [running EXCEPT !["pass"] = @ + 1]
  /\ UNCHANGED <<core, owed>>

Next == Due \/ Finish \/ Stop \/ Lose \/ StartBeside

\* Every pass ends at some time.
Spec == Init /\ [][Next]_vars /\ WF_vars(Finish)

OnePass == running["pass"] <= 1

NothingStartsAfterStop == [][Ending => running'["pass"] <= running["pass"]]_vars

ReportIsTakenUp == owed ~> (~owed \/ Ending)

StopEnds == Ending ~> (core = "stopped" /\ running["pass"] = 0)
=============================================================================

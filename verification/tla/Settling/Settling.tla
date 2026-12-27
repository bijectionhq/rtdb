------------------------------ MODULE Settling ------------------------------
\* The served-log settler of one node: LogkeeperLogs::run_served in rust/crates/cell-custody/src/logkeeper_logs.rs.
\* SettlingTransitions is written by the step that ships (logkeeper_logs/settling.rs).
EXTENDS Naturals, SettlingTransitions

CONSTANT Defect
\* owed: a settlement that the log has not taken, with a notice of it.
VARIABLES core, stopped, owed

vars == <<core, stopped, owed>>
Drive == INSTANCE ExclusiveDrive

Init == Drive!Init /\ stopped = FALSE /\ owed = FALSE

Stop == ~stopped /\ stopped' = TRUE /\ UNCHANGED <<core, owed>>
Owe == ~owed /\ owed' = TRUE /\ UNCHANGED <<core, stopped>>

Ready == (IF stopped THEN {"stop"} ELSE {}) \cup (IF owed THEN {"owed"} ELSE {})

Hear ==
  /\ \/ stopped /\ Drive!Hear("stop", "stop", Ready)
     \/ owed /\ Drive!Hear("owed", "owed", Ready)
     \/ Defect # "no-timer" /\ Drive!Hear("timer", "time_up", Ready)
  /\ UNCHANGED <<stopped, owed>>

Answer ==
  \* What becomes owed during a pass may be left for the next one.
  \/ Drive!Answer("settle", "settled") /\ owed' \in {FALSE, owed} /\ UNCHANGED stopped
  \/ Drive!Answer("settle", "failed") /\ UNCHANGED <<stopped, owed>>
  \/ Drive!Answer("read_heads", "heads_read") /\ UNCHANGED <<stopped, owed>>

Turn == Hear \/ Answer
Next == Stop \/ Owe \/ Turn

\* Every pass ends at some time, and so does every wait.
Spec == Init /\ [][Next]_vars /\ WF_vars(Turn)

OwedIsTriedAgain == owed ~> (Drive!Is.phase = "pass" \/ Drive!Ended)
StopEnds == stopped ~> Drive!Ended
\* A pass that failed is not repeated until the heads were read, which its retry time comes before.
NeverSpins == [][Drive!Is.retry => (Drive!Is.phase)' # "pass"]_vars
=============================================================================

------------------------------ MODULE Stepping ------------------------------
\* The step metrics of one process: MetricsExporter::run_steps in rust/crates/telemetry/src/metric_export/mod.rs.
\* SteppingTransitions is written by the step that ships (metric_export/stepping.rs).
EXTENDS Naturals, SteppingTransitions

CONSTANT Defect
\* late: the time of the close has passed. partial: the registry rolled its last, partial step.
VARIABLES core, asked, late, partial

vars == <<core, asked, late, partial>>
Drive == INSTANCE ExclusiveDrive

Init == Drive!Init /\ asked = FALSE /\ late = FALSE /\ partial = FALSE

Ask == ~asked /\ asked' = TRUE /\ UNCHANGED <<core, late, partial>>
Expire ==
  /\ Defect # "no-deadline" /\ ~late /\ Drive!Is \in {"finishing", "closing"}
  /\ late' = TRUE /\ UNCHANGED <<core, asked, partial>>

Ready == (IF asked THEN {"close"} ELSE {}) \cup (IF late THEN {"deadline"} ELSE {})

\* Steps roll, publications fall due and publications end at any time.
Hear ==
  /\ \/ asked /\ Drive!Hear("close", "close", Ready)
     \/ late /\ Drive!Hear("deadline", "deadline", Ready)
     \/ Drive!Hear("roll", "roll_due", Ready)
     \/ Drive!Hear("published", "published", Ready)
     \/ Drive!Hear("due", "publication_due", Ready)
  /\ UNCHANGED <<asked, late, partial>>

Work == (Drive!Answer("roll", "done") \/ Drive!Answer("publish", "done")) /\ UNCHANGED <<asked, late, partial>>
\* A destination may never answer, so nothing says that these two end.
Join ==
  /\ ~late
  /\ \/ Drive!Answer("finish_step", "done") /\ UNCHANGED partial
     \/ Drive!Answer("close_registry", "done") /\ partial' = TRUE
  /\ UNCHANGED <<asked, late>>

Next == Ask \/ Expire \/ Hear \/ Work \/ Join
Spec == Init /\ [][Next]_vars /\ WF_vars(Hear) /\ WF_vars(Work) /\ WF_vars(Expire)

CloseEnds == asked ~> Drive!Ended
\* Only a close that ran out of time leaves the partial step out.
PartialIsPublished == Drive!Ended => partial \/ late
=============================================================================

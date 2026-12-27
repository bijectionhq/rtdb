------------------------------- MODULE Tenure -------------------------------
\* One tenure of a due shard: DueRunner::run_bucket in rust/crates/cell/src/maintenance/due_runner/ranges.rs.
\* TenureTransitions is written by the step that ships (due_runner/tenure.rs).
\* Invitations and changes of the ranges never cease, and a listing never needs to end.
EXTENDS Naturals, TenureTransitions

CONSTANT Defect
\* due: the cached invitations that are due, at most two. A batch holds one.
\* child: a slow fire that was taken over still runs.
VARIABLES core, stopped, pressed, due, batch, child

vars == <<core, stopped, pressed, due, batch, child>>
world == <<stopped, pressed, due, batch, child>>
Drive == INSTANCE ExclusiveDrive

Init ==
  /\ Drive!Init
  /\ stopped = FALSE /\ pressed = FALSE /\ due = 0 /\ batch = 0 /\ child = FALSE

\* The sources that are ready. ripe: the time of a later repair has come.
Ready(ripe) ==
  {"sweep", "ranges", "invitations", "batch"}
    \cup (IF stopped THEN {"stop"} ELSE {})
    \cup (IF pressed THEN {"pressure"} ELSE {})
    \cup (IF Drive!Is.repair = "at_once" \/ (Drive!Is.repair = "later" /\ ripe) THEN {"repair"} ELSE {})
    \cup (IF child THEN {"child"} ELSE {})
    \cup (IF due > 0 THEN {"dues"} ELSE {})

Stop == ~stopped /\ stopped' = TRUE /\ UNCHANGED <<core, pressed, due, batch, child>>
Press == ~pressed /\ pressed' = TRUE /\ UNCHANGED <<core, stopped, due, batch, child>>

Woke(source, ready) ==
  \/ /\ Drive!Hear(source, [kind |-> "woke", ranks |-> FALSE, taken |-> FALSE, more |-> FALSE], ready)
     /\ UNCHANGED world
  \/ LET taken == IF due > 0 THEN 1 ELSE 0
     IN /\ Drive!Hear(source, [kind |-> "woke", ranks |-> TRUE, taken |-> taken = 1, more |-> due > 1], ready)
        /\ due' = due - taken /\ batch' = taken
        /\ UNCHANGED <<stopped, pressed, child>>

\* empty may be FALSE also where nothing is due, for an invitation that is cached for later.
Empties(n) == IF n = 0 THEN BOOLEAN ELSE {FALSE}

Invitation(ready) ==
  \/ /\ Drive!Hear("invitations", [kind |-> "armed"], ready)
     /\ due' = IF due < 2 THEN due + 1 ELSE due
     /\ UNCHANGED <<stopped, pressed, batch, child>>
  \/ /\ due > 0
     /\ \E empty \in Empties(due - 1) : Drive!Hear("invitations", [kind |-> "removed", empty |-> empty], ready)
     /\ due' = due - 1
     /\ UNCHANGED <<stopped, pressed, batch, child>>
  \/ Drive!Hear("invitations", [kind |-> "missed"], ready) /\ UNCHANGED world

Hear(ripe) ==
  LET ready == Ready(ripe) IN
  \/ "stop" \in ready /\ Drive!Hear("stop", [kind |-> "stop"], ready) /\ UNCHANGED world
  \/ /\ "pressure" \in ready /\ Defect # "pressure-unheard"
     /\ Drive!Hear("pressure", [kind |-> "pressure"], ready) /\ UNCHANGED world
  \/ "repair" \in ready /\ Drive!Hear("repair", [kind |-> "repair_due"], ready) /\ UNCHANGED world
  \/ /\ "child" \in ready /\ Drive!Hear("child", [kind |-> "child_ended"], ready)
     /\ child' = FALSE /\ UNCHANGED <<stopped, pressed, due, batch>>
  \/ "dues" \in ready /\ Woke("dues", ready)
  \/ Woke("sweep", ready)
  \/ \E own, children \in BOOLEAN, empty \in Empties(due) :
       /\ Drive!Hear("ranges", [kind |-> "ranges", own |-> own, children |-> children, empty |-> empty], ready)
       /\ UNCHANGED world
  \/ Invitation(IF Defect = "news-first" THEN {} ELSE ready)
  \/ IF batch > 0
     THEN /\ \/ Drive!Hear("batch", [kind |-> "next"], ready)
             \/ Drive!Hear("batch", [kind |-> "outranked"], ready)
          /\ UNCHANGED world
     ELSE \E empty \in Empties(due) :
            Drive!Hear("batch", [kind |-> "batch_done", empty |-> empty], ready) /\ UNCHANGED world

Answer ==
  \/ \E failed \in BOOLEAN, taken_over \in BOOLEAN :
       /\ Drive!Answer("fire", [kind |-> "fired", failed |-> failed])
       \* A child is joined before the next one is taken over.
       /\ child' = (taken_over \/ child) /\ batch' = 0
       /\ UNCHANGED <<stopped, pressed, due>>
  \/ \E failed \in BOOLEAN : Drive!Answer("merge", [kind |-> "merged", failed |-> failed]) /\ UNCHANGED world
  \/ \E split \in BOOLEAN : Drive!Answer("split", [kind |-> "split", split |-> split]) /\ UNCHANGED world
  \/ Drive!Answer("page", [kind |-> "page_failed"]) /\ UNCHANGED world
  \/ \E more, rescan, retry \in BOOLEAN :
       /\ Drive!Answer("page", [kind |-> "page", more |-> more, rescan |-> rescan, retry |-> retry])
       /\ UNCHANGED world
  \/ \E empty \in Empties(due) : Drive!Answer("close", [kind |-> "closed", empty |-> empty]) /\ UNCHANGED world

\* What is outside can interrupt an act, so hearing and answering are both turns of the one loop.
Turn == Answer \/ \E ripe \in BOOLEAN : Hear(ripe)

Next == Stop \/ Press \/ Turn

\* The loop goes on, and every act answers at some time.
Spec == Init /\ [][Next]_vars /\ WF_vars(Turn)

QuietSweep == Drive!Is.sweeping => Drive!Acts \subseteq {"fire"}

\* An act that a stop cannot interrupt ends first.
StopEnds == stopped ~> Drive!Ended
PressureEnds == pressed ~> Drive!Ended

Over == Drive!Ended \/ Drive!Is.sweeping
\* A busy shard is listed, and a long listing does not hold its dues up.
PageComes == (Drive!Is.repair = "at_once") ~> (Drive!Acts = {"page"} \/ Over)
DuesFire == (due = 2) ~> (due < 2 \/ Over)
=============================================================================

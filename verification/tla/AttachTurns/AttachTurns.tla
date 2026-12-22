----------------------------- MODULE AttachTurns -----------------------------
\* The scans for stopped fork attaches: ControlPlane::recover_attaches in rust/crates/cell/src/control/balancer.rs.
\* AttachTurnsTransitions is written by the step that ships (balancer/attach_turns.rs). An effect is named by its pool.
EXTENDS Naturals, AttachTurnsTransitions

CONSTANT Defect
VARIABLES core, running, present

vars == <<core, running, present>>
Pools == {"a", "b"}
Drive == INSTANCE ActorDrive

Init == Drive!Init /\ present \in SUBSET Pools

\* Membership changes at any time, also while a scan runs.
Change == present' \in SUBSET Pools /\ UNCHANGED <<core, running>>

Review == Drive!Arrive([kind |-> "review", present |-> present]) /\ UNCHANGED present

Finish(p) == Drive!Answer(p, [kind |-> "scanned", pool |-> p]) /\ UNCHANGED present

\* Control: a review starts a second scan of a pool that has one.
StartAgain(p) ==
  /\ Defect = "starts-again"
  /\ p \in core.busy \cap present
  /\ running' = [running EXCEPT ![p] = @ + 1]
  /\ UNCHANGED <<core, present>>

\* Control: a scan ends and the core is not told.
Lose(p) ==
  /\ Defect = "loses-an-answer"
  /\ running[p] > 0
  /\ running' = [running EXCEPT ![p] = @ - 1]
  /\ UNCHANGED <<core, present>>

Next ==
  \/ Change
  \/ Review
  \/ \E p \in Pools : Finish(p) \/ StartAgain(p) \/ Lose(p)

\* The review timer goes on, and every scan ends at some time.
Spec == Init /\ [][Next]_vars /\ WF_vars(Review) /\ \A p \in Pools : WF_vars(Finish(p))

OneScan == \A p \in Pools : running[p] <= 1

BusyIsRunning == \A p \in Pools : p \in core.busy <=> running[p] > 0

\* A pool that stays is scanned again and again, whatever the other pool and its scans do.
ResidentIsScanned ==
  \A p \in Pools : <>[](p \in present) => []<>(running[p] > 0) /\ []<>(running[p] = 0)
=============================================================================

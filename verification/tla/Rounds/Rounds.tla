------------------------------- MODULE Rounds -------------------------------
\* The rounds of a reader of a whole cell: membership::run_cell in rust/crates/cell-membership/src/membership.rs.
\* RoundsTransitions is written by the step that ships (membership/rounds.rs).
EXTENDS Naturals, RoundsTransitions

CONSTANT Defect
\* owed: the kinds that fell due since a round of theirs last started.
VARIABLES core, running, owed

vars == <<core, running, owed>>
Kinds == {"discover", "follow"}
Drive == INSTANCE ActorDrive

Init == Drive!Init /\ owed = {}

Due(k) ==
  /\ Drive!Arrive([kind |-> "due", round |-> k])
  /\ owed' = IF running'[k] > running[k] THEN owed \ {k} ELSE owed \cup {k}

\* A round of kind k ended, and what runs then is what started.
Finish(k) ==
  /\ Drive!Answer(k, [kind |-> "ended"])
  /\ owed' = {other \in owed : running'[other] = 0}

\* Control: what falls due during a round is not kept.
Forget(k) ==
  /\ Defect = "forgets"
  /\ \E other \in Kinds : running[other] > 0
  /\ owed' = owed \cup {k}
  /\ UNCHANGED <<core, running>>

\* Control: a second round starts beside the running one.
StartBeside(k) ==
  /\ Defect = "starts-beside"
  /\ \E other \in Kinds : running[other] > 0
  /\ running' = [running EXCEPT ![k] = @ + 1]
  /\ UNCHANGED <<core, owed>>

Next == \E k \in Kinds : Due(k) \/ Finish(k) \/ Forget(k) \/ StartBeside(k)

\* Every round ends at some time. Nothing is assumed of how often a kind falls due.
Spec == Init /\ [][Next]_vars /\ \A k \in Kinds : SF_vars(Finish(k))

OneRound == running["discover"] + running["follow"] <= 1

\* Neither kind starves, also where the other one falls due during each of its own rounds.
NeitherStarves == \A k \in Kinds : (k \in owed) ~> (k \notin owed)
=============================================================================

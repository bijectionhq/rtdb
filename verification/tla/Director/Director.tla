------------------------------ MODULE Director ------------------------------
\* Which due shards a node serves: DueRunner::direct in rust/crates/cell/src/maintenance/due_runner.rs.
\* DirectorTransitions is written by the step that ships (due_runner/director.rs). Every worker may return at any time.
EXTENDS Naturals, FiniteSets, DirectorTransitions

CONSTANT Defect
\* owned: the shards that this node ranks first for.
VARIABLES core, running, owned

vars == <<core, running, owned>>
Shards == {"a", "b"}
Drive == INSTANCE ActorDrive

ServeOf(k) == IF k = "a" THEN "serve_a" ELSE "serve_b"
RevokeOf(k) == IF k = "a" THEN "revoke_a" ELSE "revoke_b"
Runs(effect) == effect \in DOMAIN running /\ running[effect] > 0
Ending == core.reads \in {"stopping", "stopped"}

Init == Drive!Init /\ owned \in SUBSET Shards

\* Ranks change at any time.
Rank == owned' \in SUBSET Shards /\ UNCHANGED <<core, running>>

\* A withdrawal or a revocation is carried out when it starts, so its answer comes before anything else does.
Carrying == \E effect \in {"withdraw", "revoke_a", "revoke_b"} : Runs(effect)
Carry ==
  /\ \E effect \in {"withdraw", "revoke_a", "revoke_b"} : Runs(effect) /\ Drive!Answer(effect, [kind |-> "carried"])
  /\ UNCHANGED owned

Review == ~Carrying /\ Drive!Arrive([kind |-> "review"]) /\ UNCHANGED owned
Stop == ~Carrying /\ Drive!Arrive([kind |-> "stop"]) /\ UNCHANGED owned

List ==
  /\ ~Carrying /\ Runs("read")
  /\ Drive!Answer("read", [kind |-> "listed", shards |-> {<<k, FALSE>> : k \in owned}])
  /\ UNCHANGED owned
ListFails == ~Carrying /\ Runs("read") /\ Drive!Answer("read", [kind |-> "unlisted"]) /\ UNCHANGED owned

Admit == ~Carrying /\ Runs("admit") /\ Drive!Answer("admit", [kind |-> "admitted"]) /\ UNCHANGED owned
Withdrawn ==
  /\ ~Carrying /\ Runs("admit") /\ core.admission = "withdrawing"
  /\ Drive!Answer("admit", [kind |-> "withdrawn"])
  /\ UNCHANGED owned

Return(k) ==
  /\ ~Carrying /\ Runs(ServeOf(k))
  /\ Drive!Answer(ServeOf(k), [kind |-> "returned", shard |-> k])
  /\ UNCHANGED owned

\* Control: a worker ends and the core is not told.
Lose(k) ==
  /\ Defect = "loses-a-return"
  /\ Runs(ServeOf(k))
  /\ running' = [running EXCEPT ![ServeOf(k)] = @ - 1]
  /\ UNCHANGED <<core, owned>>

\* Control: a shard gets a second worker.
ServeBeside(k) ==
  /\ Defect = "serves-beside"
  /\ Runs(ServeOf(k))
  /\ running' = [running EXCEPT ![ServeOf(k)] = @ + 1]
  /\ UNCHANGED <<core, owned>>

Next ==
  \/ Rank \/ Carry \/ Review \/ Stop \/ List \/ ListFails \/ Admit \/ Withdrawn
  \/ \E k \in Shards : Return(k) \/ Lose(k) \/ ServeBeside(k)

\* Reviews go on, a slot is delivered or its wait withdrawn, every worker returns, and reads do not fail for ever.
Spec ==
  /\ Init /\ [][Next]_vars
  /\ WF_vars(Carry) /\ SF_vars(Review) /\ SF_vars(List) /\ SF_vars(Admit) /\ SF_vars(Withdrawn)
  /\ \A k \in Shards : SF_vars(Return(k))

OneOfEach == \A effect \in DOMAIN running \ {"withdraw", "revoke_a", "revoke_b"} : running[effect] <= 1

HeldIsServed == \A k \in Shards : (\E held \in core.held : held[1] = k) <=> Runs(ServeOf(k))

PendingIsFree == \A i \in DOMAIN core.pending : ~Runs(ServeOf(core.pending[i][1]))

\* A shard that stays owned is served again and again, whatever the other shard does.
OwnedIsServed ==
  \A k \in Shards : <>[](k \in owned /\ ~Ending) => []<>Runs(ServeOf(k)) /\ []<>~Runs(ServeOf(k))

NothingStartsAfterStop ==
  [][Ending => \A effect \in DOMAIN running \ {"withdraw"} : running'[effect] <= running[effect]]_vars

StopDrains == Ending ~> \A effect \in DOMAIN running : running[effect] = 0
=============================================================================

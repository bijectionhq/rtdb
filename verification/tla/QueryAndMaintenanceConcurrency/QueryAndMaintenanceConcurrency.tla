------------------- MODULE QueryAndMaintenanceConcurrency -------------------
\* Query held-judgement & CPU-budgeted cursor execution, ordered parallel morsel
\* and partition scan workers, materialized replay, vector/text-score admission,
\* deterministic batch/plan selection, and maintenance driver cycles, worker
\* job connections, lease-held renewal, and merge input-io prefetch for:
\* rust/crates/query (context/held_judgement.rs, cursor.rs, operators.rs,
\*   query_cpu.rs, text_score_admission.rs),
\* rust/crates/query (keys/batch.rs, materialized.rs, morsel.rs, operators/materialized.rs),
\* rust/crates/budget (memory/turns.rs),
\* rust/crates/query-scan (partition.rs, side_index/capture.rs),
\* rust/crates/maintenance (driver.rs, jobs.rs, jobs/renewal.rs, merge/input_io.rs),
\* rust/crates/plan (optimize.rs, physical.rs),
\* rust/crates/resolve (lower/dml.rs),
\* rust/crates/sql-indexes (vector/read.rs),
\* rust/crates/columnar (interleave.rs, lib.rs),
\* rust/crates/format (batch/selected.rs, ipc/projection.rs, trie/metadata.rs),
\* and rust/crates/text-epochs (epochs.rs).
EXTENDS Naturals

CONSTANTS MaxMorsels, MaxWorkers

VARIABLES
  queryState,       \* Query execution state: "idle", "running", "cancelling", "done".
  activeWorkers,    \* Parallel morsel/partition scan workers currently running.
  completedMorsels, \* Morsels finished by workers and buffered for ordered emission.
  emittedMorsels,   \* Morsels emitted in exact plan/index order.
  maintState,       \* Maintenance driver state: "idle", "running_cycle", "stopping", "stopped".
  jobLeaseHeld,     \* Whether a held compaction/rewrite job currently holds a valid lease.
  jobCancelled,     \* Whether the active maintenance job was cancelled by erase or disconnect.
  eraseObserved     \* Whether an erasure invalidated the current rewrite renewal window.

vars == <<queryState, activeWorkers, completedMorsels, emittedMorsels, maintState, jobLeaseHeld, jobCancelled, eraseObserved>>

QueryStates == {"idle", "running", "cancelling", "done"}
MaintStates == {"idle", "running_cycle", "stopping", "stopped"}

\* Turns (budget memory/turns.rs) lends one overdraft at a time. Requests 1 and 2 wait in that order,
\* 3 is the synchronous holder and 0 is nobody. A release wakes the front and hands nothing over.
FrontTurn(waiting) == IF waiting = {} THEN 0 ELSE CHOOSE w \in waiting : \A v \in waiting : w <= v

TakeTurn(line) ==
  IF line.held = 0 /\ line.waiting = {} THEN [line EXCEPT !.held = 3] ELSE line

PollTurn(line, request) ==
  IF line.held = 0 /\ (line.waiting = {} \/ FrontTurn(line.waiting) = request)
  THEN [line EXCEPT !.held = request, !.waiting = @ \ {request}]
  ELSE [line EXCEPT !.waiting = @ \cup {request}]

ReleaseTurn(line) == [line EXCEPT !.held = 0, !.woken = FrontTurn(line.waiting)]

\* Dropping Request passes the wake on only if it was next and the turn is free.
CancelTurn(line, request) ==
  IF request \notin line.waiting THEN line
  ELSE LET rest == line.waiting \ {request}
           next == line.held = 0 /\ FrontTurn(line.waiting) = request
       IN [line EXCEPT !.waiting = rest, !.woken = IF next THEN FrontTurn(rest) ELSE @]

OverdraftTurns ==
  \A cancel \in 0..2, early \in BOOLEAN :
    LET start == [held |-> 3, waiting |-> {}, woken |-> 0]
        both == PollTurn(PollTurn(start, 1), 2)
        before == IF early THEN CancelTurn(both, cancel) ELSE both
        released == ReleaseTurn(before)
        free == IF early THEN released ELSE CancelTurn(released, cancel)
        heir == IF cancel = 1 THEN 2 ELSE 1
        other == 3 - heir
        taken == PollTurn(free, heir)
    IN /\ both.held = 3 /\ both.waiting = {1, 2}
       /\ free.held = 0 /\ free.woken = heir
       /\ TakeTurn(free) = free
       /\ (cancel = 0 => PollTurn(free, other).held = 0)
       /\ taken.held = heir /\ taken.waiting = (IF cancel = 0 THEN {other} ELSE {})
       /\ PollTurn(taken, other).held = heir

\* ReplayBinding::admit (query operators/materialized.rs) holds the state lock while it opens a deferred input
\* for the check alone. Dropped or done, it leaves the input to ReplayBinding::replay.
AdmitBinding(binding, dropped) ==
  IF binding.state = "unopened"
  THEN [binding EXCEPT !.checks = IF binding.deferred THEN @ + 1 ELSE @,
                       !.answer = IF binding.deferred /\ dropped THEN "none" ELSE "ready"]
  ELSE [binding EXCEPT !.answer = binding.state]

\* A replay that is dropped during its write leaves "cancelled" behind, and nobody reads the input twice.
ReplayInput(binding, outcome) ==
  IF binding.state = "unopened"
  THEN [binding EXCEPT !.opens = @ + 1, !.state = outcome, !.answer = outcome]
  ELSE [binding EXCEPT !.answer = binding.state]

AdmissionLeavesInput ==
  \A deferred, dropped \in BOOLEAN, outcome \in {"ready", "failed", "cancelled"} :
    LET start == [state |-> "unopened", deferred |-> deferred, checks |-> 0, opens |-> 0, answer |-> "none"]
        checked == AdmitBinding(start, dropped)
        read == ReplayInput(checked, outcome)
        again == ReplayInput(read, "ready")
        late == AdmitBinding(read, FALSE)
    IN /\ checked.state = "unopened" /\ checked.opens = 0
       /\ checked.checks = (IF deferred THEN 1 ELSE 0)
       /\ (checked.answer = "none") <=> (deferred /\ dropped)
       /\ read.opens = 1 /\ again.opens = 1 /\ again.answer = outcome
       /\ late.checks = checked.checks /\ late.answer = outcome

\* PartitionCapture::routers (query-scan side_index/capture.rs) fetches both router tables at the one head that
\* it read from its partition, while folds publish newer ones. The charge grows with the rows. It
\* goes to the caller with them, and a refusal or a dropped fetch gives it back.
FetchRouters(read, limit) ==
  IF read.owner # "fetch" THEN read
  ELSE IF read.used = limit THEN [read EXCEPT !.owner = "refused", !.used = 0]
  ELSE [read EXCEPT !.used = @ + 1, !.rows = @ \cup {read.pinned}]

DropFetch(read) ==
  IF read.owner = "fetch" THEN [read EXCEPT !.owner = "dropped", !.used = 0] ELSE read

RouterCapture ==
  \A limit \in 0..2, cancelAt \in 0..3, publishAt \in 0..2 :
    LET pass(read, step) ==
          LET moved == IF publishAt = step THEN [read EXCEPT !.head = @ + 1] ELSE read
          IN IF cancelAt = step THEN DropFetch(moved) ELSE moved
        start == [head |-> 1, pinned |-> 1, rows |-> {}, used |-> 0, owner |-> "fetch"]
        one == FetchRouters(pass(start, 0), limit)
        two == pass(FetchRouters(pass(one, 1), limit), 2)
        given == IF two.owner = "fetch" THEN [two EXCEPT !.owner = "caller"] ELSE two
    IN /\ given.head = 2 /\ given.rows \subseteq {1}
       /\ one.used <= limit /\ two.used <= limit
       /\ (given.owner = "caller") <=> (limit = 2 /\ cancelAt = 3)
       /\ given.used = (IF given.owner = "caller" THEN 2 ELSE 0)

TypeOK ==
  /\ queryState \in QueryStates
  /\ activeWorkers \in 0..MaxWorkers
  /\ completedMorsels \in 0..MaxMorsels
  /\ emittedMorsels \in 0..MaxMorsels
  /\ maintState \in MaintStates
  /\ jobLeaseHeld \in BOOLEAN
  /\ jobCancelled \in BOOLEAN
  /\ eraseObserved \in BOOLEAN

Init ==
  /\ queryState = "idle"
  /\ activeWorkers = 0
  /\ completedMorsels = 0
  /\ emittedMorsels = 0
  /\ maintState = "idle"
  /\ jobLeaseHeld = FALSE
  /\ jobCancelled = FALSE
  /\ eraseObserved = FALSE

StartQuery ==
  /\ queryState = "idle"
  /\ queryState' = "running"
  /\ UNCHANGED <<activeWorkers, completedMorsels, emittedMorsels, maintState, jobLeaseHeld, jobCancelled, eraseObserved>>

SpawnMorselWorker ==
  /\ queryState = "running"
  /\ activeWorkers < MaxWorkers
  /\ completedMorsels + activeWorkers < MaxMorsels
  /\ activeWorkers' = activeWorkers + 1
  /\ UNCHANGED <<queryState, completedMorsels, emittedMorsels, maintState, jobLeaseHeld, jobCancelled, eraseObserved>>

FinishMorselWorker ==
  /\ queryState = "running"
  /\ activeWorkers > 0
  /\ completedMorsels < MaxMorsels
  /\ activeWorkers' = activeWorkers - 1
  /\ completedMorsels' = completedMorsels + 1
  /\ UNCHANGED <<queryState, emittedMorsels, maintState, jobLeaseHeld, jobCancelled, eraseObserved>>

EmitNextMorsel ==
  /\ queryState = "running"
  /\ emittedMorsels < completedMorsels
  /\ emittedMorsels' = emittedMorsels + 1
  /\ UNCHANGED <<queryState, activeWorkers, completedMorsels, maintState, jobLeaseHeld, jobCancelled, eraseObserved>>

FinishQueryNormal ==
  /\ queryState = "running"
  /\ activeWorkers = 0
  /\ emittedMorsels = MaxMorsels
  /\ queryState' = "done"
  /\ UNCHANGED <<activeWorkers, completedMorsels, emittedMorsels, maintState, jobLeaseHeld, jobCancelled, eraseObserved>>

CancelQuery ==
  /\ queryState = "running"
  /\ queryState' = "cancelling"
  /\ UNCHANGED <<activeWorkers, completedMorsels, emittedMorsels, maintState, jobLeaseHeld, jobCancelled, eraseObserved>>

AbortWorker ==
  /\ queryState = "cancelling"
  /\ activeWorkers > 0
  /\ activeWorkers' = activeWorkers - 1
  /\ UNCHANGED <<queryState, completedMorsels, emittedMorsels, maintState, jobLeaseHeld, jobCancelled, eraseObserved>>

FinishQueryCancel ==
  /\ queryState = "cancelling"
  /\ activeWorkers = 0
  /\ queryState' = "done"
  /\ UNCHANGED <<activeWorkers, completedMorsels, emittedMorsels, maintState, jobLeaseHeld, jobCancelled, eraseObserved>>

StartMaintCycle ==
  /\ maintState = "idle"
  /\ ~eraseObserved
  /\ maintState' = "running_cycle"
  /\ jobLeaseHeld' = TRUE
  /\ jobCancelled' = FALSE
  /\ UNCHANGED <<queryState, activeWorkers, completedMorsels, emittedMorsels, eraseObserved>>

ObserveEraseOrDisconnect ==
  /\ maintState = "running_cycle"
  /\ ~jobCancelled
  /\ eraseObserved' = TRUE
  /\ jobCancelled' = TRUE
  /\ jobLeaseHeld' = FALSE
  /\ UNCHANGED <<queryState, activeWorkers, completedMorsels, emittedMorsels, maintState>>

FinishMaintCycle ==
  /\ maintState = "running_cycle"
  /\ maintState' = "idle"
  /\ jobLeaseHeld' = FALSE
  /\ UNCHANGED <<queryState, activeWorkers, completedMorsels, emittedMorsels, jobCancelled, eraseObserved>>

StopMaint ==
  /\ maintState \in {"idle", "running_cycle"}
  /\ maintState' = "stopping"
  /\ jobCancelled' = TRUE
  /\ jobLeaseHeld' = FALSE
  /\ UNCHANGED <<queryState, activeWorkers, completedMorsels, emittedMorsels, eraseObserved>>

CompleteMaintStop ==
  /\ maintState = "stopping"
  /\ maintState' = "stopped"
  /\ jobLeaseHeld' = FALSE
  /\ UNCHANGED <<queryState, activeWorkers, completedMorsels, emittedMorsels, jobCancelled, eraseObserved>>

Next ==
  \/ StartQuery
  \/ SpawnMorselWorker
  \/ FinishMorselWorker
  \/ EmitNextMorsel
  \/ FinishQueryNormal
  \/ CancelQuery
  \/ AbortWorker
  \/ FinishQueryCancel
  \/ StartMaintCycle
  \/ ObserveEraseOrDisconnect
  \/ FinishMaintCycle
  \/ StopMaint
  \/ CompleteMaintStop

Spec ==
  /\ Init
  /\ [][Next]_vars
  /\ WF_vars(AbortWorker \/ FinishQueryCancel)
  /\ WF_vars(CompleteMaintStop)

\* Safety invariants.
WorkersWithinBound ==
  activeWorkers <= MaxWorkers

OrderedMorselEmission ==
  emittedMorsels <= completedMorsels /\ completedMorsels + activeWorkers <= MaxMorsels

DoneQueryHasNoWorkers ==
  queryState = "done" => activeWorkers = 0

HeldJobRequiresActiveCycle ==
  jobLeaseHeld => (maintState = "running_cycle" /\ ~jobCancelled /\ ~eraseObserved)

StoppedMaintHasNoLease ==
  maintState \in {"stopping", "stopped"} => ~jobLeaseHeld

\* Temporal safety & liveness properties.
EmittedMonotone ==
  [][emittedMorsels' >= emittedMorsels]_vars

CancelledQueryDrains ==
  (queryState = "cancelling") ~> (queryState = "done")

MaintStopCompletes ==
  (maintState = "stopping") ~> (maintState = "stopped")
=============================================================================

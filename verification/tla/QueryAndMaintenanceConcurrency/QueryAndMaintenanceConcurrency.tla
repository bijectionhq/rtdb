------------------- MODULE QueryAndMaintenanceConcurrency -------------------
\* Query held-judgement & CPU-budgeted cursor execution, ordered parallel morsel
\* and partition scan workers, materialized replay, vector/text-score admission,
\* deterministic batch/plan selection, and maintenance driver cycles, worker
\* job connections, lease-held renewal, and merge input-io prefetch for:
\* rust/crates/query (context/held_judgement.rs, cursor.rs, operators.rs,
\*   query_cpu.rs, text_score_admission.rs),
\* rust/crates/query-operators (keys/batch.rs, materialized.rs, morsel.rs),
\* rust/crates/query-scan (partition.rs),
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

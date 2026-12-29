-------------------- MODULE StorageAndEffectsConcurrency --------------------
\* Persisted root-fetch/prefetch lookahead, disk/peer read-tier cache lifecycle,
\* blob IO-region cancellation & drain, blocking scratch offload/drop, lineage
\* fork-fence gate renewal & unanswered-end recovery, fork-upload staging drain,
\* erase/reclaim ledger collection, caller-bounded polling, and deterministic act/cancellation/span
\* recording protocol for:
\* rust/crates/fold-persisted (catalog/pages/read.rs, durable_roots/fetch.rs,
\*   persisted/page_reader.rs,
\*   persisted/visible.rs, read.rs),
\* rust/crates/{read (read/series.rs), sim (handle.rs), embedded (inline.rs)},
\* rust/crates/read-tiers (disk_cache.rs, peer_cache.rs),
\* rust/crates/lineage (lineage/fork_fence/gate.rs),
\* rust/crates/blob (io_region.rs, spaces.rs),
\* rust/crates/effects (act.rs, cancel.rs, deterministic.rs),
\* rust/crates/scratch (lib.rs),
\* rust/crates/{fork-staging (staging.rs), store (register.rs)},
\* rust/crates/erase-ledger (closed_units.rs),
\* rust/crates/reclaim-ledger (collection.rs),
\* and rust/crates/observe (recording.rs).
EXTENDS Naturals

CONSTANTS MaxPrefetch, MaxIo

VARIABLES
  regionState,      \* Blob IO-region lifecycle: "open", "draining", "drained".
  ioActive,         \* Active admitted blob IO and blocking offload tasks.
  prefetchInFlight, \* Bounded lookahead page prefetches / root fetches in flight.
  cacheState,       \* Disk/read-tier cache writer state: "running", "stopping", "stopped".
  stagedWrites,     \* Buffered disk-cache or fork-upload staging writes.
  gateState,        \* Lineage fork-fence gate state: "open", "renewing", "ending", "ended".
  gateUnanswered    \* Whether an idle-end request went unanswered and blocks admission.

vars == <<regionState, ioActive, prefetchInFlight, cacheState, stagedWrites, gateState, gateUnanswered>>

RegionStates == {"open", "draining", "drained"}
CacheStates == {"running", "stopping", "stopped"}
GateStates == {"open", "renewing", "ending", "ended"}

\* series::resident (including select_samples), SimHandle's now and run_inline
\* own the future on the caller's task and poll with a no-op waker.
\* A self-wake cannot add a poll to the budget.
PollLimit(caller) == IF caller = "inline" THEN 4096 ELSE 1

PollStep(left, ready) ==
  LET rest == left - 1 IN
  IF ready THEN [action |-> "return", remaining |-> 0]
  ELSE IF rest = 0 THEN [action |-> "refuse", remaining |-> 0]
  ELSE [action |-> "repoll", remaining |-> rest]

\* After any prefix of pending polls the caller has exactly limit - used left.
\* Only a retry retains the future, and its budget strictly decreases.
BoundedPolling ==
  \A caller \in {"resident", "now", "inline"} :
    LET limit == PollLimit(caller) IN
    \A used \in 0..(limit - 1), ready \in BOOLEAN :
      LET step == PollStep(limit - used, ready) IN
      /\ (step.action = "return") <=> ready
      /\ (step.action = "refuse") <=> (~ready /\ used + 1 = limit)
      /\ (step.action = "repoll") <=> (~ready /\ used + 1 < limit)
      /\ IF step.action = "repoll"
         THEN step.remaining > 0 /\ used + 1 + step.remaining = limit
         ELSE step.remaining = 0

TypeOK ==
  /\ regionState \in RegionStates
  /\ ioActive \in 0..MaxIo
  /\ prefetchInFlight \in 0..MaxPrefetch
  /\ cacheState \in CacheStates
  /\ stagedWrites \in 0..2
  /\ gateState \in GateStates
  /\ gateUnanswered \in BOOLEAN

Init ==
  /\ regionState = "open"
  /\ ioActive = 0
  /\ prefetchInFlight = 0
  /\ cacheState = "running"
  /\ stagedWrites = 0
  /\ gateState = "open"
  /\ gateUnanswered = FALSE

StartIo ==
  /\ regionState = "open"
  /\ ioActive < MaxIo
  /\ ioActive' = ioActive + 1
  /\ UNCHANGED <<regionState, prefetchInFlight, cacheState, stagedWrites, gateState, gateUnanswered>>

FinishIo ==
  /\ ioActive > 0
  /\ ioActive' = ioActive - 1
  /\ UNCHANGED <<regionState, prefetchInFlight, cacheState, stagedWrites, gateState, gateUnanswered>>

StartPrefetch ==
  /\ regionState = "open"
  /\ prefetchInFlight < MaxPrefetch
  /\ prefetchInFlight' = prefetchInFlight + 1
  /\ UNCHANGED <<regionState, ioActive, cacheState, stagedWrites, gateState, gateUnanswered>>

FinishPrefetch ==
  /\ prefetchInFlight > 0
  /\ prefetchInFlight' = prefetchInFlight - 1
  /\ UNCHANGED <<regionState, ioActive, cacheState, stagedWrites, gateState, gateUnanswered>>

BeginRegionDrain ==
  /\ regionState = "open"
  /\ regionState' = "draining"
  /\ UNCHANGED <<ioActive, prefetchInFlight, cacheState, stagedWrites, gateState, gateUnanswered>>

CompleteRegionDrain ==
  /\ regionState = "draining"
  /\ ioActive = 0
  /\ prefetchInFlight = 0
  /\ regionState' = "drained"
  /\ UNCHANGED <<ioActive, prefetchInFlight, cacheState, stagedWrites, gateState, gateUnanswered>>

StageCacheWrite ==
  /\ cacheState = "running"
  /\ stagedWrites < 2
  /\ stagedWrites' = stagedWrites + 1
  /\ UNCHANGED <<regionState, ioActive, prefetchInFlight, cacheState, gateState, gateUnanswered>>

FlushCacheWrite ==
  /\ stagedWrites > 0
  /\ stagedWrites' = stagedWrites - 1
  /\ UNCHANGED <<regionState, ioActive, prefetchInFlight, cacheState, gateState, gateUnanswered>>

BeginCacheStop ==
  /\ cacheState = "running"
  /\ cacheState' = "stopping"
  /\ UNCHANGED <<regionState, ioActive, prefetchInFlight, stagedWrites, gateState, gateUnanswered>>

CompleteCacheStop ==
  /\ cacheState = "stopping"
  /\ stagedWrites = 0
  /\ cacheState' = "stopped"
  /\ UNCHANGED <<regionState, ioActive, prefetchInFlight, stagedWrites, gateState, gateUnanswered>>

StartGateRenew ==
  /\ gateState = "open"
  /\ ~gateUnanswered
  /\ gateState' = "renewing"
  /\ UNCHANGED <<regionState, ioActive, prefetchInFlight, cacheState, stagedWrites, gateUnanswered>>

FinishGateRenew ==
  /\ gateState = "renewing"
  /\ gateState' = "open"
  /\ UNCHANGED <<regionState, ioActive, prefetchInFlight, cacheState, stagedWrites, gateUnanswered>>

BeginGateEnd ==
  /\ gateState = "open"
  /\ gateState' = "ending"
  /\ UNCHANGED <<regionState, ioActive, prefetchInFlight, cacheState, stagedWrites, gateUnanswered>>

UnansweredGateEnd ==
  /\ gateState = "ending"
  /\ ~gateUnanswered
  /\ gateUnanswered' = TRUE
  /\ UNCHANGED <<regionState, ioActive, prefetchInFlight, cacheState, stagedWrites, gateState>>

SettleRecoveredGate ==
  /\ gateState = "ending"
  /\ gateUnanswered
  /\ gateState' = "open"
  /\ gateUnanswered' = FALSE
  /\ UNCHANGED <<regionState, ioActive, prefetchInFlight, cacheState, stagedWrites>>

CompleteGateEnd ==
  /\ gateState = "ending"
  /\ ~gateUnanswered
  /\ gateState' = "ended"
  /\ UNCHANGED <<regionState, ioActive, prefetchInFlight, cacheState, stagedWrites, gateUnanswered>>

Next ==
  \/ StartIo
  \/ FinishIo
  \/ StartPrefetch
  \/ FinishPrefetch
  \/ BeginRegionDrain
  \/ CompleteRegionDrain
  \/ StageCacheWrite
  \/ FlushCacheWrite
  \/ BeginCacheStop
  \/ CompleteCacheStop
  \/ StartGateRenew
  \/ FinishGateRenew
  \/ BeginGateEnd
  \/ UnansweredGateEnd
  \/ SettleRecoveredGate
  \/ CompleteGateEnd

Spec ==
  /\ Init
  /\ [][Next]_vars
  /\ WF_vars(FinishIo \/ FinishPrefetch \/ CompleteRegionDrain)
  /\ WF_vars(FlushCacheWrite \/ CompleteCacheStop)
  /\ WF_vars(CompleteGateEnd \/ SettleRecoveredGate)

\* Safety invariants.
IoWithinCap ==
  ioActive <= MaxIo

PrefetchWithinBound ==
  prefetchInFlight <= MaxPrefetch

DrainedRegionEmpty ==
  regionState = "drained" => (ioActive = 0 /\ prefetchInFlight = 0)

StoppedCacheEmpty ==
  cacheState = "stopped" => stagedWrites = 0

UnansweredEndBlocksRenew ==
  gateUnanswered => gateState = "ending"

\* Liveness: draining regions, stopping caches, and ending fork-fence gates settle.
RegionDrainCompletes ==
  (regionState = "draining") ~> (regionState = "drained")

CacheStopCompletes ==
  (cacheState = "stopping") ~> (cacheState = "stopped")

GateEndingSettles ==
  (gateState = "ending") ~> (gateState \in {"open", "ended"})
=============================================================================

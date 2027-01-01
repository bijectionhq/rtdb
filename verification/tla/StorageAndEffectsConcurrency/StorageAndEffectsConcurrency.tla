-------------------- MODULE StorageAndEffectsConcurrency --------------------
\* Persisted root-fetch/prefetch lookahead, disk/peer read-tier cache lifecycle,
\* blob IO-region cancellation & drain, blocking scratch offload/drop, lineage
\* fork-fence gate renewal & unanswered-end recovery, fork-upload staging drain,
\* erase/reclaim ledger collection, caller-bounded polling, and deterministic act/cancellation/span
\* recording protocol for:
\* rust/crates/fold-persisted (catalog/pages/read.rs, durable_roots/fetch.rs,
\*   persisted/page_reader.rs,
\*   persisted/visible.rs, read.rs),
\* rust/crates/{read (read/series.rs), sim (clock.rs, handle.rs), embedded (inline.rs, log.rs, upkeep.rs)},
\* rust/crates/read-tiers (disk_cache.rs, peer_cache.rs),
\* rust/crates/lineage (lineage/fork_fence/gate.rs),
\* rust/crates/blob (io_region.rs, spaces.rs),
\* rust/crates/effects (act.rs, cancel.rs, deterministic.rs, task.rs),
\* rust/crates/local-log (client.rs),
\* rust/crates/scratch (lib.rs),
\* rust/crates/unit-store (nvme_cache.rs, unit_store.rs),
\* rust/crates/{erasure (storage.rs), tx (replay.rs)},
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

\* An accepted effects::task::spawn belongs to the current runtime.
\* DirectoryRuntime::spawn submits to the log worker even outside a runtime.
SubmitTask(directory, caller) ==
  [queued |-> IF directory THEN "worker" ELSE caller, handle |-> TRUE, replies |-> 0]

RunTask(job, executor, ready) ==
  IF job.queued # executor \/ ~ready THEN job
  ELSE [job EXCEPT !.queued = "none", !.replies = @ + 1]

\* Drop the plain JoinHandle before the first poll, while waiting, or after reply.
\* The directory task retains its Spawned handle throughout.
SpawnOwnership ==
  \A directory \in BOOLEAN, dropAt \in 0..2 :
    \A caller \in (IF directory THEN {"caller", "outside"} ELSE {"caller"}) :
      LET owner == IF directory THEN "worker" ELSE "caller"
          other == IF directory THEN "caller" ELSE "worker"
          detach(job, at) == IF ~directory /\ dropAt = at THEN [job EXCEPT !.handle = FALSE] ELSE job
          start == detach(SubmitTask(directory, caller), 0)
          waiting == detach(RunTask(start, owner, FALSE), 1)
          wrong == RunTask(waiting, other, TRUE)
          done == detach(RunTask(wrong, owner, TRUE), 2)
      IN /\ waiting.replies = 0 /\ wrong = waiting
         /\ done.handle = directory /\ done.replies = 1
         /\ RunTask(done, owner, TRUE) = done

\* SimClock returns the original task outside a runtime.
\* On its single thread, dropping Spawned between polls aborts unfinished work.
SimSpawn(tasks, inside) ==
  IF inside THEN [returned |-> {}, running |-> tasks, replies |-> 0]
  ELSE [returned |-> tasks, running |-> {}, replies |-> 0]

SimPoll(job, ready) ==
  IF ready /\ job.running # {} THEN [job EXCEPT !.running = {}, !.replies = @ + 1]
  ELSE job

SimSpawnOwnership ==
  \A task \in {1, 2}, dropAt \in 0..2 :
    LET refused == SimSpawn({task}, FALSE)
        retry == SimSpawn(refused.returned, TRUE)
        abort(job, at) == IF dropAt = at THEN [job EXCEPT !.running = {}] ELSE job
        waiting == abort(SimPoll(abort(retry, 0), FALSE), 1)
        done == abort(SimPoll(waiting, TRUE), 2)
    IN /\ refused.returned = {task} /\ SimPoll(refused, TRUE) = refused
       /\ retry.returned = {} /\ retry.running = {task}
       /\ waiting.replies = 0
       /\ done.replies = (IF dropAt = 2 THEN 1 ELSE 0)
       /\ done.running = {}
       /\ SimPoll(done, TRUE) = done

\* Two seats suffice to distinguish equal deadlines from either strict order.
\* A second poll replaces the waker at the same seat before the clock steps.
SleepPoll(line, seat, deadline, waker) ==
  IF deadline <= line.now THEN line
  ELSE [line EXCEPT !.sleepers =
          {s \in @ : s.seat # seat} \cup {[seat |-> seat, due |-> deadline, wake |-> waker]}]

ClockStep(line) ==
  IF line.sleepers = {} THEN [line EXCEPT !.woken = {}]
  ELSE LET first == CHOOSE s \in line.sleepers : \A t \in line.sleepers : s.due <= t.due
           due == {s \in line.sleepers : s.due <= first.due}
       IN [now |-> first.due, sleepers |-> line.sleepers \ due, woken |-> {s.wake : s \in due}]

SimSleepWakeups ==
  \A a, b \in 1..2, cancel \in BOOLEAN :
    LET empty == [now |-> 0, sleepers |-> {}, woken |-> {}]
        both == SleepPoll(SleepPoll(empty, 0, a, "old"), 1, b, "other")
        replaced == SleepPoll(both, 0, a, "new")
        live == IF cancel THEN [replaced EXCEPT !.sleepers = {s \in @ : s.seat # 0}] ELSE replaced
        first == ClockStep(live)
        second == ClockStep(first)
    IN /\ first.now = (IF cancel \/ b < a THEN b ELSE a)
       /\ ("new" \in first.woken) <=> (~cancel /\ a <= b)
       /\ ("other" \in first.woken) <=> (b <= a \/ cancel)
       /\ first.woken \cap second.woken = {}
       /\ first.woken \cup second.woken = (IF cancel THEN {"other"} ELSE {"new", "other"})
       /\ second.now = (IF cancel \/ a < b THEN b ELSE a)
       /\ second.sleepers = {}
       /\ SleepPoll(second, 1, b, "again") = second

\* Upkeep::start creates a capacity-one wake channel. Its worker drains a
\* queued wake even after disconnect, but disconnect interrupts a retry pause.
UpkeepWake(u) == [u EXCEPT !.queued = TRUE]

UpkeepReceive(u, elapsed) ==
  IF u.queued THEN [u EXCEPT !.queued = FALSE, !.runs = @ + 1]
  ELSE IF ~u.connected THEN [u EXCEPT !.stopped = TRUE]
  ELSE IF u.retry /\ elapsed THEN [u EXCEPT !.runs = @ + 1]
  ELSE u

UpkeepShutdown ==
  \A failed, queued, closing, elapsed \in BOOLEAN :
    LET idle == [queued |-> FALSE, connected |-> TRUE, retry |-> FALSE, runs |-> 0, stopped |-> FALSE]
        first == UpkeepReceive(UpkeepWake(UpkeepWake(idle)), FALSE)
        busy == IF queued THEN UpkeepWake(first) ELSE first
        returned == [busy EXCEPT !.retry = failed, !.connected = ~closing]
        next == UpkeepReceive(returned, elapsed)
        joined == IF next.stopped THEN next ELSE UpkeepReceive([next EXCEPT !.connected = FALSE], TRUE)
    IN /\ first.runs = 1 /\ ~first.queued
       /\ next.runs = (IF queued \/ (~closing /\ failed /\ elapsed) THEN 2 ELSE 1)
       /\ next.stopped = (closing /\ ~queued)
       /\ joined.stopped /\ ~joined.queued /\ joined.runs = next.runs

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

\* Executor::capture and TaskGroup::capture answer only inside a runtime and keep that runtime.
\* Executor::start hands out a plain JoinHandle. TaskGroup::start and PageReads::start keep the task,
\* so dropping the owner aborts it before its first poll and between polls. Work submitted from
\* another thread still runs on the runtime that was captured.
StartOwned(inside, grouped) ==
  [home |-> IF inside THEN "opening" ELSE "none", live |-> inside, grouped |-> grouped, replies |-> 0]

PollOwned(job, runtime, ready) ==
  IF ~job.live \/ job.home # runtime \/ ~ready THEN job
  ELSE [job EXCEPT !.live = FALSE, !.replies = @ + 1]

DropOwner(job) == IF job.grouped THEN [job EXCEPT !.live = FALSE] ELSE job

TaskGroupOwnership ==
  \A inside, grouped \in BOOLEAN, dropAt \in 0..2 :
    LET release(job, step) == IF dropAt = step THEN DropOwner(job) ELSE job
        start == release(StartOwned(inside, grouped), 0)
        waiting == release(PollOwned(start, "opening", FALSE), 1)
        foreign == PollOwned(waiting, "caller", TRUE)
        done == release(PollOwned(foreign, "opening", TRUE), 2)
    IN /\ waiting.replies = 0 /\ foreign = waiting
       /\ waiting.live = (inside /\ (~grouped \/ dropAt = 2))
       /\ done.replies = (IF inside /\ (~grouped \/ dropAt = 2) THEN 1 ELSE 0)
       /\ ~done.live /\ PollOwned(done, "opening", TRUE) = done

\* Worker::start, or SteppedWorker::start once its thread told that the runtime was built, gives a worker.
\* Worker::try_run_inline polls once on the caller's thread and drops a pending future. It polls
\* nothing beside a stepped worker. Worker::run then moves the one reply sender into the job, so
\* an answer, a panic and a stopped worker each end the caller's wait.
InlineCall(stepped, prompt) ==
  [polls |-> IF stepped THEN 0 ELSE 1, answer |-> IF ~stepped /\ prompt THEN "value" ELSE "none"]

SubmitCall(worker) == [answer |-> IF worker = "stopped" THEN "error" ELSE "none"]

EndCall(call, event) ==
  IF call.answer # "none" THEN call
  ELSE [call EXCEPT !.answer = IF event = "ready" THEN "value" ELSE "error"]

\* A panic unwinds the one stepped thread. On the pooled runtime it ends only its own task.
WorkerAfter(worker, stepped, event) ==
  IF stepped /\ event = "panic" THEN "stopped" ELSE worker

LogCallDispatch ==
  \A built, stepped, prompt, sooner \in BOOLEAN, first, second \in {"ready", "panic"} :
    LET worker == IF built THEN "running" ELSE "stopped"
        inline == InlineCall(stepped, prompt)
        one == SubmitCall(worker)
        two == SubmitCall(worker)
        \* The pool can end the second call before the first one. The stepped thread cannot.
        beside == IF stepped \/ ~sooner THEN two ELSE EndCall(two, second)
        ended == EndCall(one, first)
        left == WorkerAfter(worker, stepped, first)
        last == EndCall(beside, IF left = "stopped" THEN "shutdown" ELSE second)
    IN /\ inline.polls <= 1
       /\ (inline.answer = "value") <=> (prompt /\ ~stepped)
       /\ (one.answer = "none") <=> built
       /\ (stepped /\ built) => beside.answer = "none"
       /\ (ended.answer = "value") <=> (built /\ first = "ready")
       /\ (last.answer = "value") <=> (built /\ second = "ready" /\ ~(stepped /\ first = "panic"))
       /\ ended.answer # "none" /\ last.answer # "none"

\* NvmeCache::open gives the only receiver of a bounded queue to one thread. A full queue drops the
\* fill. Dropping the cache closes the queue, and the thread ends once it has emptied it.
OfferFill(line) ==
  IF line.queued = 1 THEN [line EXCEPT !.dropped = @ + 1] ELSE [line EXCEPT !.queued = 1]

TakeFill(line) ==
  IF line.queued = 1 THEN [line EXCEPT !.queued = 0, !.filled = @ + 1]
  ELSE IF line.open THEN line ELSE [line EXCEPT !.stopped = TRUE]

FillWorkerStops ==
  \A offered \in 0..2, closing \in BOOLEAN :
    LET idle == [queued |-> 0, dropped |-> 0, filled |-> 0, open |-> TRUE, stopped |-> FALSE]
        one == IF offered > 0 THEN OfferFill(idle) ELSE idle
        two == IF offered > 1 THEN OfferFill(one) ELSE one
        next == TakeFill([two EXCEPT !.open = ~closing])
        last == TakeFill(next)
    IN /\ last.filled = (IF offered = 0 THEN 0 ELSE 1)
       /\ last.filled + last.dropped = offered
       /\ last.stopped = closing /\ last.queued = 0

\* Ring::populate retires the overlapping entry before the first byte changes (phase 1), writes without
\* the index lock (phase 2) and publishes only a whole write that no forget overtook (phase 3).
\* Local::read reads on a blocking thread, so a reader of the old entry can cross all of it.
\* Bytes 1 and 2 are the two pages, and 0 is a torn or failed write. Entry 0 is no entry.
SlotAt(phase, written, forgotten) ==
  [bytes |-> IF phase < 2 THEN 1 ELSE IF phase = 3 /\ written THEN 2 ELSE 0,
   entry |-> IF phase = 0 THEN 1 ELSE IF phase = 3 /\ written /\ ~forgotten THEN 2 ELSE 0]

CacheReadsWhole ==
  \A written, forgotten \in BOOLEAN, looked \in 0..3 :
    \A landed \in looked..3 :
      LET held == SlotAt(looked, written, forgotten).entry
          slot == SlotAt(landed, written, forgotten)
          hit == held # 0 /\ slot.bytes = held
          \* NvmeCache::lookup removes only the entry that it read.
          kept == IF held # 0 /\ ~hit /\ slot.entry = held THEN 0 ELSE slot.entry
      IN /\ (held = 1) => (hit <=> landed < 2)
         /\ (held = 2) => hit
         /\ (forgotten => held # 2)
         /\ kept = slot.entry

\* page_cache (erasure storage.rs) detaches PageCache::ageing, which holds the cache weakly.
\* The pass drops the cache between two ticks. The next tick ends the task without touching it.
AgeTick(task, held) ==
  IF task.ended THEN task
  ELSE IF held THEN [task EXCEPT !.turns = @ + 1]
  ELSE [task EXCEPT !.ended = TRUE]

PassCacheAges ==
  \A dropAt \in 0..2 :
    LET start == [turns |-> 0, ended |-> FALSE]
        one == AgeTick(start, dropAt > 0)
        two == AgeTick(one, dropAt > 1)
        last == AgeTick(two, FALSE)
    IN /\ last.turns = dropAt /\ last.ended
       /\ (dropAt = 0 => one.ended) /\ (dropAt < 2 => two.ended)
       /\ (dropAt > 0 => ~one.ended)

\* EmbeddedLog::replace_root checks its fence under the image lock, stores and reads back the new image,
\* moves the basis of the log by a trim that its own epoch must still hold, and only then retires
\* the other images. Image 0 is the old root, and an owner names the image that it stores.
ReplaceStep(log, owner, step) ==
  CASE step = 0 -> [log EXCEPT !.may = (owner = log.epoch)]
    [] step = 1 -> IF log.may THEN [log EXCEPT !.images = @ \cup {owner}] ELSE log
    [] step = 2 -> IF log.may /\ owner = log.epoch THEN [log EXCEPT !.basis = owner]
                   ELSE [log EXCEPT !.may = FALSE]
    [] OTHER -> IF log.may THEN [log EXCEPT !.images = {log.basis}] ELSE log

\* The process can end after any step, and another writer can fence this one before the trim.
RootSurvivesReplacement ==
  \A owner \in 1..2, done \in 0..3, fenced \in BOOLEAN :
    LET start == [epoch |-> 2, may |-> FALSE, basis |-> 0, images |-> {0}]
        checked == ReplaceStep(start, owner, 0)
        stored == IF done >= 1 THEN ReplaceStep(checked, owner, 1) ELSE checked
        met == IF fenced THEN [stored EXCEPT !.epoch = 3] ELSE stored
        moved == IF done >= 2 THEN ReplaceStep(met, owner, 2) ELSE met
        last == IF done = 3 THEN ReplaceStep(moved, owner, 3) ELSE moved
    IN /\ stored.basis \in stored.images /\ moved.basis \in moved.images /\ last.basis \in last.images
       /\ (owner = 1) => (last.images = {0} /\ last.basis = 0)
       /\ (last.basis = 2) <=> (owner = 2 /\ done >= 2 /\ ~fenced)
       /\ (last.images = {2}) <=> (owner = 2 /\ done = 3 /\ ~fenced)

\* Committed::yield_once (tx replay.rs) wakes its own task and is pending once, then it is ready.
YieldPoll(turn) ==
  IF turn.yielded THEN [turn EXCEPT !.ready = TRUE]
  ELSE [turn EXCEPT !.yielded = TRUE, !.wakes = @ + 1]

\* Committed::scan_frame reads, asks why a fenced read failed, and yields before it reads again.
\* A trim or the end of 32 retries answers instead.
FencedRead(scan, trimmed) ==
  IF trimmed \/ scan.retries = 32 THEN [scan EXCEPT !.reads = @ + 1, !.ended = TRUE]
  ELSE LET pending == YieldPoll([yielded |-> FALSE, ready |-> FALSE, wakes |-> scan.wakes])
           resumed == YieldPoll(pending)
       IN [reads |-> scan.reads + 1, ended |-> FALSE, wakes |-> resumed.wakes,
           retries |-> IF ~pending.ready /\ resumed.ready THEN scan.retries + 1 ELSE scan.retries]

FencedScanYields ==
  \A used \in 0..32, trimmed \in BOOLEAN :
    LET scan == [reads |-> used, retries |-> used, wakes |-> used, ended |-> FALSE]
        next == FencedRead(scan, trimmed)
    IN /\ next.ended <=> (trimmed \/ used = 32)
       /\ next.reads = used + 1
       /\ next.wakes = next.retries /\ next.retries <= 32
       /\ next.retries = (IF next.ended THEN used ELSE used + 1)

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

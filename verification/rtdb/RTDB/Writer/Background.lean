import Std

/-!
WriterBackground.tla checks finite instances of these writer scheduling decisions.
Readiness means observed by this poll, not eventual completion of a spawned task.
-/
namespace RTDB.Writer.Background

inductive Wake where
  | pending | changed | closed | timeout
  deriving DecidableEq

/-- applied_watch.rs::changed polls the receiver first, including its error path. -/
def wake (unseen closed due : Bool) : Wake :=
  if unseen then .changed else if closed then .closed else if due then .timeout else .pending

theorem timeout_only_if_receiver_pending (u c d : Bool) :
    wake u c d = .timeout ↔ u = false ∧ c = false ∧ d = true := by
  cases u <;> cases c <;> cases d <;> decide

inductive SendEvent where
  | reserve | firstPoll | detach | observe | release | notify
  deriving DecidableEq

/-- home_log.rs::send for a normally completing append, including a dropped receiver.
The tail after detach can interleave with subsequent sends. -/
def send (closed pending : Bool) : List SendEvent :=
  if closed then [] else
    [.reserve, .firstPoll] ++ (if pending then [.detach] else []) ++ [.observe, .release, .notify]

theorem detached_work_already_polled (closed pending : Bool)
    (h : SendEvent.detach ∈ send closed pending) :
    send closed pending = [.reserve, .firstPoll, .detach, .observe, .release, .notify] := by
  cases closed <;> cases pending <;> simp [send] at *

inductive Timer where
  | waiting | armed (deadline : Nat) | expired | parked
  deriving DecidableEq

/-- writer/leave.rs::overdue. The input is the selected watch result.
A simultaneous deadline and reset allow either winner in the unbiased select. -/
inductive Signal where
  | asked | reset | disconnected | tick

def advance (now wait limit : Nat) : Timer → Signal → Timer
  | .waiting, .asked => .armed (min limit (now + wait))
  | .armed _, .reset => .waiting
  | .armed due, .tick => if due ≤ now then .expired else .armed due
  | .waiting, .disconnected | .armed _, .disconnected => .parked
  | timer, _ => timer

theorem reset_discards_old_deadline (old now wait limit : Nat) :
    advance now wait limit (advance now wait limit (.armed old) .reset) .asked =
      .armed (min limit (now + wait)) := rfl

theorem expiration_requires_due_tick (now wait limit due : Nat) (s : Signal) :
    advance now wait limit (.armed due) s = .expired ↔ s = .tick ∧ due ≤ now := by
  cases s <;> by_cases h : due ≤ now <;> simp [advance, h]

inductive Landing where
  | pending | committed | refused | rolled | unknown
inductive Answer where
  | wait | acknowledge | definite | retryRoll | unknown | closeUnknown
  deriving DecidableEq

/-- writer/append.rs::observe gives the landed future priority.
Acknowledge means entering batch.acknowledge, which can still fail. -/
def observe (overdue admitted : Bool) : Landing → Answer
  | .pending => if overdue then .closeUnknown else .wait
  | .committed => if admitted then .acknowledge else .unknown
  | .refused => .definite
  | .rolled => .retryRoll
  | .unknown => .unknown

theorem close_only_for_unresolved_flight (l : Landing) (d a : Bool) :
    observe d a l = .closeUnknown ↔ l = .pending ∧ d = true := by
  cases l <;> cases d <;> cases a <;> simp [observe]

theorem commit_rechecks_seat_even_at_deadline (d : Bool) :
    observe d false .committed = .unknown ∧ observe d true .committed = .acknowledge :=
  ⟨rfl, rfl⟩

/-- cut_evidence.rs::archive_full_packs counts unfinished handles only. -/
def launch (running owed : Bool) : Bool := !running && owed

theorem at_most_one_full_pack_worker (running owed : Bool) :
    launch (running || launch running owed) owed = false := by
  cases running <;> cases owed <;> decide

/-- kept_packets.rs::archive_owed holds the shared mutex across the snapshot,
certification and publication. -/
def acquire (owner : Option Nat) (worker : Nat) : Option Nat :=
  match owner with
  | none => some worker
  | some id => some id

theorem competing_archive_cannot_replace_owner (owner : Nat) (contenders : List Nat) :
    contenders.foldl acquire (some owner) = some owner := by
  induction contenders with
  | nil => rfl
  | cons _ _ ih => exact ih

/-- One pack after certification under the lock.
An earlier lost reply can leave the entire range already indexed or retired. -/
def canAdvance (covered keysPublished indexPublished : Bool) : Bool :=
  covered || (keysPublished && indexPublished)

theorem fresh_pack_needs_both_publications (keys index : Bool) :
    canAdvance false keys index = true ↔ keys = true ∧ index = true := by
  cases keys <;> cases index <;> decide

theorem full_pack_retry_after_failure (owed : Bool) :
    launch false owed = owed := by
  cases owed <;> decide

inductive CacheEvent where
  | stage | allocate | spawnAgeing | expose | replay | project
  deriving DecidableEq

inductive CachePath where
  | database | existingBirth | rejected | stagedImport

/-- flush.rs::page_cache and fork/import.rs::import_image.
The successful import trace may stop at any failing operation.
Early returns before staging never start an ageing task. -/
def cache : CachePath → List CacheEvent
  | .database => [.allocate, .spawnAgeing, .expose]
  | .existingBirth | .rejected => []
  | .stagedImport => [.stage, .allocate, .spawnAgeing, .expose, .replay, .project]

theorem exposed_cache_has_one_prior_spawn (p : CachePath) (h : CacheEvent.expose ∈ cache p) :
    ((cache p).takeWhile (· != .expose)).count .spawnAgeing = 1 := by
  cases p with
  | database | stagedImport => decide
  | existingBirth | rejected => simp [cache] at h

theorem birth_retry_skips_ageing :
    CacheEvent.spawnAgeing ∉ cache .existingBirth := by decide

inductive ReorderResult where
  | waiting | retry | refused
  deriving DecidableEq

/-- writer.rs::wait_for_reorder polls local_changed before the capped sleep.
The clock read after selection can cross the deadline even when progress won. -/
def reorderResult (unseen closed : Bool) (lapse deadline pollNow afterWake : Nat) : ReorderResult :=
  match wake unseen closed (decide (min lapse deadline ≤ pollNow)) with
  | .pending => .waiting
  | .closed => .refused
  | .changed | .timeout => if afterWake < deadline then .retry else .refused

theorem retry_requires_progress_or_open_timer (u c : Bool) (l d p a : Nat) :
    reorderResult u c l d p a = .retry ↔
      (u = true ∨ (c = false ∧ min l d ≤ p)) ∧ a < d := by
  cases u <;> cases c <;> by_cases due : min l d ≤ p <;>
    by_cases early : a < d <;> simp [reorderResult, wake, due, early]

theorem closed_beats_ready_sleep (l d p a : Nat) :
    reorderResult false true l d p a = .refused := by
  simp [reorderResult, wake]

theorem progress_at_deadline_is_refused (c : Bool) (l d p : Nat) :
    reorderResult true c l d p d = .refused := by
  simp [reorderResult, wake]

/-- writer.rs::await_pair starts with the dispatch barrier vacant.
Project the FIFO onto submission identities.
On a tie either branch may win, and a failed entry reply skips selection.
An empty queue contributes no head whether pending or disconnected. -/
def pairSplit (entered due chooseTimer : Bool) (fifo : List Nat) : List Nat × List Nat :=
  if entered && !(due && chooseTimer) then (fifo.take 1, fifo.drop 1) else ([], fifo)

theorem barrier_preserves_dispatch_order (e d t : Bool) (fifo : List Nat) :
    (pairSplit e d t fifo).1 ++ (pairSplit e d t fifo).2 = fifo := by
  unfold pairSplit
  split
  · cases fifo <;> simp
  · simp

theorem timer_tie_keeps_head (x : Nat) (xs : List Nat) :
    pairSplit true true true (x :: xs) = ([], x :: xs) ∧
    pairSplit true true false (x :: xs) = ([x], xs) :=
  ⟨rfl, rfl⟩

/-- observe_first_write arms the second wait only after delivering the first key.
The second wait observes queue readiness without consuming another submission. -/
def pairArmed (entered due chooseTimer delivered : Bool) (batchable : Nat → Bool)
    (fifo : List Nat) : Bool :=
  match (pairSplit entered due chooseTimer fifo).1 with
  | [head] => batchable head && delivered
  | _ => false

theorem second_wait_requires_delivered_batchable_head (e d t ok : Bool)
    (batchable : Nat → Bool) (x : Nat) (xs : List Nat) :
    pairArmed e d t ok batchable (x :: xs) = true ↔
      e = true ∧ (d && t) = false ∧ batchable x = true ∧ ok = true := by
  cases e <;> cases d <;> cases t <;> simp [pairArmed, pairSplit]

namespace HoldPoll

inductive ReadStep where
  | lease | state | tip
  deriving DecidableEq

inductive LogSample where
  | failed | missing | closed | lost | parked (through : Nat) | writing
  deriving DecidableEq

inductive Outcome where
  | failed | fenced | ended | read (through : Nat) | retry (live : Bool)
  deriving DecidableEq

/-- pipeline/erasure/hold.rs::poll_stream, projected onto attempted reads and result.
The outer option records read failure, so an absent lease is a successful sample.
Coverage and liveness use that same sample even if the lease changes during the log reads. -/
def poll {L : Type} (covers : Option L → Nat → Bool) (live : L → Bool)
    (sample : Option (Option L)) (log : LogSample) (tip : Option Nat) :
    List ReadStep × Outcome :=
  match sample with
  | none => ([.lease], .failed)
  | some lease =>
    match log with
    | .failed => ([.lease, .state], .failed)
    | .missing => ([.lease, .state], .fenced)
    | .closed | .lost => ([.lease, .state], .ended)
    | .parked through => ([.lease, .state], .read through)
    | .writing =>
      let result : Outcome := match tip with
        | none => .failed
        | some n => if covers lease n then .read n else .retry (lease.any live)
      ([.lease, .state, .tip], result)

variable {L : Type} (covers : Option L → Nat → Bool) (live : L → Bool)

theorem tip_only_after_lease_and_writing (s : Option (Option L)) (g : LogSample) (t : Option Nat) :
    (poll covers live s g t).1 = [.lease, .state, .tip] ↔ s ≠ none ∧ g = .writing := by
  cases s <;> cases g <;> simp [poll]

theorem read_requires_rest_or_covered_tip (s : Option (Option L)) (g : LogSample)
    (t : Option Nat) (n : Nat) :
    (poll covers live s g t).2 = .read n ↔
      ∃ lease, s = some lease ∧
        (g = .parked n ∨ (g = .writing ∧ t = some n ∧ covers lease n = true)) := by
  cases s with
  | none => simp [poll]
  | some lease =>
    cases g <;> simp [poll]
    cases t with
    | none => simp
    | some m =>
      by_cases h : m = n
      · subst m
        cases hc : covers lease n <;> simp [hc]
      · cases hc : covers lease m <;> simp [hc, h]

theorem uncovered_retries_with_sampled_liveness (lease : Option L) (n : Nat)
    (h : covers lease n = false) :
    poll covers live (some lease) .writing (some n) =
      ([.lease, .state, .tip], .retry (lease.any live)) := by
  simp [poll, h]

end HoldPoll

end RTDB.Writer.Background

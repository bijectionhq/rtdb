import Std
import RTDB.Writer.RootLife
import RTDB.Writer.Window
import Logkeeper.Fold
import Logkeeper.Settlement

/-!
# The writer model

One module, two namespaces: `RTDB.Writer.SeatRoll` (seat tenure, residency and the verdicts over a held seat, formerly
`RTDB/Writer/SeatRoll.lean`) and `RTDB.System.Multi.Schedule` (every schedule of the writer, publication and replay,
formerly `RTDB/System/Multi/Schedule.lean`), which derives `SeatRoll.WriterSettled` at every reachable state.
Declaration names are unchanged. The module imports nothing from `RTDB.System`, so `RTDB.Serve` may read the seat
half.
-/

namespace RTDB.Writer.SeatRoll

structure Segment where
  id : Nat
  base : Nat
  deriving DecidableEq

structure Stand where
  segment : Segment
  tail : List Segment
  deriving DecidableEq

structure Seat where
  stand : Stand
  capability : Option Segment

def Coherent (seat : Seat) : Prop :=
  ∀ segment, seat.capability = some segment → segment = seat.stand.segment

inductive Reseal where
  | won (fresh : Segment)
  | refusedBeforeFence
  | lost

def finishRoll (seat : Seat) : Reseal → Seat
  | .won fresh => ⟨⟨fresh, seat.stand.tail ++ [seat.stand.segment]⟩, some fresh⟩
  | .refusedBeforeFence => seat
  | .lost => { seat with capability := none }

theorem roll_keeps_capability_and_stand_coherent (seat : Seat) (result : Reseal)
    (before : Coherent seat) : Coherent (finishRoll seat result) := by
  cases result with
  | won fresh => simp [Coherent, finishRoll]
  | refusedBeforeFence => exact before
  | lost => simp [Coherent, finishRoll]

theorem won_roll_reaches_the_predecessor (seat : Seat) (fresh : Segment) :
    (finishRoll seat (.won fresh)).stand.tail = seat.stand.tail ++ [seat.stand.segment] ∧
      (finishRoll seat (.won fresh)).capability = some fresh := by
  exact ⟨rfl, rfl⟩

theorem refusal_restores_the_original_capability (seat : Seat) :
    (finishRoll seat .refusedBeforeFence).capability = seat.capability ∧
      (finishRoll seat .lost).capability = none := ⟨rfl, rfl⟩

def forget (seat : Seat) (dropped : Nat) : Seat :=
  { seat with stand := { seat.stand with tail := seat.stand.tail.filter (fun seg => decide (seg.id ≠ dropped)) } }

theorem a_roll_uses_the_tail_after_a_covered_drop
    (seat : Seat) (fresh : Segment) (dropped : Nat) (wasTail : seat.stand.segment.id ≠ dropped) :
    ∀ segment ∈ (finishRoll (forget seat dropped) (.won fresh)).stand.tail, segment.id ≠ dropped := by
  intro segment membership
  change segment ∈ seat.stand.tail.filter (fun seg => decide (seg.id ≠ dropped)) ++
      [seat.stand.segment] at membership
  rcases List.mem_append.mp membership with oldTail | former
  · exact of_decide_eq_true (List.mem_filter.mp oldTail).2
  · have same := List.mem_singleton.mp former
    simpa [same] using wasTail

structure Register where
  version : Nat
  segment : Segment

def install (head : Register) (expected : Nat) (fresh : Segment) (prepared : Bool) : Option Register :=
  if expected = head.version ∧ prepared = true then some ⟨head.version + 1, fresh⟩ else none

theorem head_cas_requires_current_version_and_prepared_key
    (head next : Register) (expected : Nat) (fresh : Segment) (prepared : Bool)
    (won : install head expected fresh prepared = some next) :
    expected = head.version ∧ prepared = true ∧ next.version = head.version + 1 ∧ next.segment = fresh := by
  by_cases admitted : expected = head.version ∧ prepared = true
  · have same : (⟨head.version + 1, fresh⟩ : Register) = next := by
      simpa [install, admitted] using won
    subst next
    exact ⟨admitted.1, admitted.2, rfl, rfl⟩
  · simp [install, admitted] at won

inductive AppendOutcome where
  | committed | expired | refused | unknown

def sends (prior : Segment) (position : Nat) (first : AppendOutcome) (afterRoll : Option Segment) :
    List (Segment × Nat) :=
  (prior, position) :: match first, afterRoll with
  | .expired, some fresh => [(fresh, position)]
  | _, _ => []

theorem only_definite_expiry_can_retry (prior : Segment) (position : Nat) (first : AppendOutcome)
    (afterRoll : Option Segment) :
    (sends prior position first afterRoll).length = 2 ↔ first = .expired ∧ afterRoll.isSome := by
  cases first <;> cases afterRoll <;> simp [sends]

theorem expiry_retries_exactly_once_at_the_original_position (prior fresh : Segment) (position : Nat) :
    sends prior position .expired (some fresh) = [(prior, position), (fresh, position)] := rfl

theorem unknown_is_never_retried_by_the_seat (prior : Segment) (position : Nat) (afterRoll : Option Segment) :
    sends prior position .unknown afterRoll = [(prior, position)] := by
  cases afterRoll <;> rfl

def landedOnFirst (outcome : AppendOutcome) (recoveredUnknown : Bool) : Nat :=
  match outcome with
  | .committed => 1
  | .unknown => if recoveredUnknown then 1 else 0
  | .expired | .refused => 0

def landedOnRetry (outcome : AppendOutcome) (afterRoll : Option Segment) (retryLanded : Bool) : Nat :=
  match outcome, afterRoll with
  | .expired, some _ => if retryLanded then 1 else 0
  | _, _ => 0

theorem a_seat_resend_does_not_duplicate_a_landing (outcome : AppendOutcome)
    (afterRoll : Option Segment) (recoveredUnknown retryLanded : Bool) :
    landedOnFirst outcome recoveredUnknown + landedOnRetry outcome afterRoll retryLanded ≤ 1 := by
  cases outcome <;> cases afterRoll <;> cases recoveredUnknown <;> cases retryLanded <;>
    simp [landedOnFirst, landedOnRetry]

theorem a_won_roll_keeps_the_recovered_segment (seat : Seat) (fresh : Segment) :
    seat.stand.segment ∈ (finishRoll seat (.won fresh)).stand.tail := by
  exact List.mem_append_right _ List.mem_cons_self

def beginRoll (inFlight : Nat) : Bool := decide (inFlight = 0)

theorem exclusive_roll_waits_for_every_call (inFlight : Nat) :
    beginRoll inFlight = true ↔ inFlight = 0 := by
  simp [beginRoll]

inductive ReadTurn where
  | read | wait | fenced
  deriving DecidableEq

def observe (published observed : Segment) (rollInFlight : Bool) : ReadTurn :=
  if observed = published then .read else if rollInFlight then .wait else .fenced

theorem a_fresh_segment_found_during_roll_waits_for_publication (published fresh : Segment)
    (different : fresh ≠ published) :
    observe published fresh true = .wait ∧ observe fresh fresh false = .read := by
  simp [observe, different]

def sealVersion (head : Register) (stand : Stand) : Option Nat :=
  if head.segment.id = stand.segment.id then some head.version else none

theorem seal_uses_the_version_naming_the_seat (head : Register) (stand : Stand) (version : Nat) :
    sealVersion head stand = some version ↔ head.segment.id = stand.segment.id ∧ head.version = version := by
  by_cases sameSegment : head.segment.id = stand.segment.id <;> simp [sealVersion, sameSegment]

def rolledEnd (fresh : Segment) : Nat := fresh.base - 1

def forkCut (requested : Option Nat) (rolled : Option Segment) : Option Nat :=
  requested.orElse (fun () => rolled.map rolledEnd)

theorem a_head_fork_after_roll_uses_the_recovered_end (fresh : Segment) :
    forkCut none (some fresh) = some (fresh.base - 1) := rfl

def unfencedSnapshot (observedFence : Bool) (keepersFence : Option Bool) : Bool :=
  !observedFence && keepersFence == some false

def admitsRollAfterDrain (inFlight : Nat) (fenceSeen : Bool) : Bool :=
  beginRoll inFlight && !fenceSeen

theorem a_fence_or_unknown_drained_after_a_clear_sample_still_blocks_roll
    (inFlight : Nat) :
    unfencedSnapshot false (some false) = true ∧ admitsRollAfterDrain inFlight true = false := by
  simp [unfencedSnapshot, admitsRollAfterDrain]

theorem an_unfenced_drained_seat_can_roll (inFlight : Nat) :
    admitsRollAfterDrain inFlight false = true ↔ inFlight = 0 := by
  simp [admitsRollAfterDrain, beginRoll]

inductive RollDecision where
  | inPlace | fenced | lost
  deriving DecidableEq

def raceReply (won : Bool) (capabilityReturned : Bool) : RollDecision :=
  if won then .inPlace else if capabilityReturned then .fenced else .lost

def keepsSeat : RollDecision → Bool
  | .inPlace => true
  | .fenced | .lost => false

theorem a_lost_cas_never_keeps_the_seat (returned : Bool) :
    keepsSeat (raceReply false returned) = false := by
  cases returned <;> rfl

theorem a_fencers_won_cas_leaves_the_roll_no_second_install
    {before winner : Register} {expected : Nat} {fencing rolling : Segment}
    (won : install before expected fencing true = some winner) :
    install winner expected rolling true = none := by
  obtain ⟨expectedVersion, _, newVersion, _⟩ :=
    head_cas_requires_current_version_and_prepared_key before winner expected fencing true won
  have stale : expected ≠ winner.version := by omega
  simp [install, stale]

def orphan (prepared won : Bool) : Bool := prepared && !won

theorem a_prepared_genesis_that_lost_remains_an_orphan : orphan true false = true := rfl

inductive Quorum where
  | zeroOne | zeroTwo | oneTwo | all

def Quorum.members : Quorum → List Nat
  | .zeroOne => [0, 1]
  | .zeroTwo => [0, 2]
  | .oneTwo => [1, 2]
  | .all => [0, 1, 2]

theorem keepers_quorums_intersect (acked fenced : Quorum) :
    ∃ keeper ∈ acked.members, keeper ∈ fenced.members := by
  cases acked <;> cases fenced <;>
    first | exact ⟨0, by decide, by decide⟩ | exact ⟨1, by decide, by decide⟩ | exact ⟨2, by decide, by decide⟩

structure FenceCut where
  predecessor : Nat
  quorum : Quorum
  accepted : Nat → Nat
  through : Nat
  includes : ∀ keeper ∈ quorum.members, accepted keeper ≤ through

theorem the_fencers_end_covers_every_acknowledged_append
    (acked : Quorum) (certificate : FenceCut) (position : Nat)
    (accepted : ∀ keeper ∈ acked.members, keeper ∈ certificate.quorum.members →
      position ≤ certificate.accepted keeper) :
    position ≤ certificate.through := by
  obtain ⟨keeper, acknowledged, fenced⟩ := keepers_quorums_intersect acked certificate.quorum
  exact Nat.le_trans (accepted keeper acknowledged fenced) (certificate.includes keeper fenced)

/-- Both attempts have reached their CAS, so the preparation required by each transition has completed. -/
def certifiedCAS (head : Register) (expected : Nat) (replacement : Segment)
    (certificate : FenceCut) : Option Register :=
  if certificate.predecessor = head.segment.id then install head expected replacement true else none

theorem a_seal_cannot_install_against_another_predecessor
    (head : Register) (replacement : Segment) (certificate : FenceCut)
    (foreign : certificate.predecessor ≠ head.segment.id) :
    certifiedCAS head head.version replacement certificate = none := by
  simp [certifiedCAS, foreign]

theorem the_first_certified_cas_wins_and_covers_the_acknowledged_prefix
    (head : Register) (first next : Segment) (firstFence nextFence : FenceCut)
    (firstBinds : firstFence.predecessor = head.segment.id)
    (nextBinds : nextFence.predecessor = head.segment.id) :
    ∃ winner alternative,
      certifiedCAS head head.version first firstFence = some winner ∧
      certifiedCAS head head.version next nextFence = some alternative ∧
      certifiedCAS winner head.version next nextFence = none ∧
      ∀ (acked : Quorum) (position : Nat),
        (∀ keeper ∈ acked.members, keeper ∈ firstFence.quorum.members →
          position ≤ firstFence.accepted keeper) → position ≤ firstFence.through := by
  let winner : Register := ⟨head.version + 1, first⟩
  let alternative : Register := ⟨head.version + 1, next⟩
  refine ⟨winner, alternative, ?_, ?_, ?_, ?_⟩
  · simp [certifiedCAS, firstBinds, install, winner]
  · simp [certifiedCAS, nextBinds, install, alternative]
  · have stale : head.version ≠ winner.version := by
      change head.version ≠ head.version + 1
      omega
    simp [certifiedCAS, install, stale]
  · exact fun acked position accepted =>
      the_fencers_end_covers_every_acknowledged_append acked firstFence position accepted

theorem a_roll_losing_to_a_certified_fencer_tears_down_and_leaves_an_orphan
    (head : Register) (fencer roll : Segment) (fence rollFence : FenceCut)
    (fenceBinds : fence.predecessor = head.segment.id)
    (rollBinds : rollFence.predecessor = head.segment.id) (returned : Bool) :
    ∃ winner,
      certifiedCAS head head.version fencer fence = some winner ∧
      certifiedCAS winner head.version roll rollFence = none ∧
      keepsSeat (raceReply false returned) = false ∧ orphan true false = true := by
  obtain ⟨winner, _, installed, _, lost, _⟩ :=
    the_first_certified_cas_wins_and_covers_the_acknowledged_prefix head fencer roll fence rollFence fenceBinds rollBinds
  exact ⟨winner, installed, lost, a_lost_cas_never_keeps_the_seat returned,
    a_prepared_genesis_that_lost_remains_an_orphan⟩

def fenceEnd (accepted : Nat → Nat) (quorum : Quorum) : Nat :=
  (quorum.members.map accepted).foldl max 0

theorem different_quorums_can_recover_different_unacknowledged_tails :
    let accepted := fun keeper : Nat => if keeper = 0 then 11 else 10
    fenceEnd accepted .zeroOne = 11 ∧ fenceEnd accepted .oneTwo = 10 := by decide

/-! ## One seat lifecycle, as residency judges it

`SeatPhase` (`writer/src/pipeline/seat.rs`) and its single residency projection `SeatOccupancy`
(`spec/writer.allium` Seat lifecycle). Which phase a failure leaves the writer in, over every schedule, is lane 01's
`RTDB.System.Multi.Schedule` (`settled`, `serving_not_owed`, `recovering_armed`, `retry_progress`, `fence_withdraws`,
with controls `Schedule.Control.roll_strands` for `9f760b4312` and `idle_unarmed`, `fence_stranded` for `7b1fb9d5c8`);
`WriterSettled` below is what those laws give a phase, taken as a hypothesis rather than modelled again, and
`Schedule.writer_settled` derives it at every reachable writer state (`Schedule.no_stranded_seat` composes the two).
This section proves the residency half: every verdict the node residency takes over a held seat is a function of its
occupancy, so a settled writer's seat is released, redirected, held by a writer that serves or retries, or held by a
writer whose roll is in flight (which `Schedule.roll_resolves` settles). -/

inductive Phase where
  | unseated
  | vacant (epoch : Nat)
  | serving (epoch : Nat)
  | recovering (epoch : Nat)
  | parked (epoch : Nat)
  | handedOff
  deriving DecidableEq, Repr

inductive Occupancy where
  | occupied (epoch : Nat)
  | handedOff
  | vacated
  deriving DecidableEq, Repr

/-- `SeatPhase::occupancy`: a recovering writer occupies its seat. -/
def occupancy : Phase → Occupancy
  | .serving epoch => .occupied epoch
  | .recovering epoch => .occupied epoch
  | .handedOff => .handedOff
  | .unseated => .vacated
  | .vacant _ => .vacated
  | .parked _ => .vacated

/-- `SeatOccupancy::holds`: `held_verdict` and `require_in_tenure` accept, `seat_from` reuses and `Seats::roll` rolls. -/
def Occupancy.holds : Occupancy → Nat → Bool
  | .occupied epoch, held => epoch == held
  | .handedOff, _ => false
  | .vacated, _ => false

/-- `SeatOccupancy::releases`: `Seats::hygiene` and a failed `Seats::roll` release. -/
def Occupancy.releases : Occupancy → Nat → Bool
  | .occupied epoch, held => epoch != held
  | .handedOff, _ => false
  | .vacated, _ => true

/-- What `Schedule.settled` gives the writer phase at every reachable state (`Schedule.writer_settled`): a serving
writer with no roll in flight owes no boundary cut (`serving_not_owed`), and a recovering one owes none and has its
retry armed (`recovering_armed`). A serving writer whose roll is in flight owes its boundary cut
(`Schedule.Control.roll_in_flight`), so `serving` assumes `rolling = false`. -/
structure WriterSettled (phase : Phase) (rolling owed armed : Bool) : Prop where
  serving : ∀ epoch, phase = .serving epoch → rolling = false → owed = false
  recovering : ∀ epoch, phase = .recovering epoch → owed = false ∧ armed = true

/-- No stranded seat: the seat of a settled writer, held by residency at `held`, is released, redirects to a successor,
serves with no boundary owed, recovers with its retry armed, or serves with its roll in flight. -/
theorem failure_settles (phase : Phase) (rolling owed armed : Bool) (held : Nat)
    (settled : WriterSettled phase rolling owed armed) :
    (occupancy phase).releases held = true ∨ occupancy phase = .handedOff ∨
      (phase = .serving held ∧ owed = false) ∨
      (phase = .recovering held ∧ owed = false ∧ armed = true) ∨
      (phase = .serving held ∧ rolling = true) := by
  cases phase with
  | unseated => exact Or.inl rfl
  | vacant epoch => exact Or.inl rfl
  | parked epoch => exact Or.inl rfl
  | handedOff => exact Or.inr (Or.inl rfl)
  | serving epoch =>
      by_cases same : epoch = held
      · subst same
        cases rolling with
        | false => exact Or.inr (Or.inr (Or.inl ⟨rfl, settled.serving epoch rfl rfl⟩))
        | true => exact Or.inr (Or.inr (Or.inr (Or.inr ⟨rfl, rfl⟩)))
      · exact Or.inl (by simp [occupancy, Occupancy.releases, same])
  | recovering epoch =>
      by_cases same : epoch = held
      · subst same
        exact Or.inr (Or.inr (Or.inr (Or.inl ⟨rfl, settled.recovering epoch rfl⟩)))
      · exact Or.inl (by simp [occupancy, Occupancy.releases, same])

/-- Every residency verdict follows occupancy: released exactly when neither held nor handed off. -/
theorem verdicts_follow_occupancy (occ : Occupancy) (held : Nat) :
    (occ.releases held = true ↔ (occ.holds held = false ∧ occ ≠ .handedOff)) := by
  cases occ with
  | occupied epoch => simp [Occupancy.releases, Occupancy.holds]
  | handedOff => simp [Occupancy.releases, Occupancy.holds]
  | vacated => simp [Occupancy.releases, Occupancy.holds]

/-- A held seat is accepted, released or redirected: never two of them, and never none. -/
theorem one_verdict (occ : Occupancy) (held : Nat) :
    (occ.holds held = true ∧ occ.releases held = false ∧ occ ≠ .handedOff) ∨
      (occ.holds held = false ∧ occ.releases held = true ∧ occ ≠ .handedOff) ∨
      (occ.holds held = false ∧ occ.releases held = false ∧ occ = .handedOff) := by
  cases occ with
  | occupied epoch =>
      by_cases same : epoch = held
      · subst same
        exact Or.inl ⟨by simp [Occupancy.holds], by simp [Occupancy.releases], by simp⟩
      · exact Or.inr (Or.inl ⟨by simp [Occupancy.holds, same], by simp [Occupancy.releases, same], by simp⟩)
  | handedOff => exact Or.inr (Or.inr ⟨rfl, rfl, rfl⟩)
  | vacated => exact Or.inr (Or.inl ⟨rfl, rfl, by simp⟩)

theorem recovering_is_held (epoch : Nat) :
    (occupancy (.recovering epoch)).holds epoch = true ∧
      (occupancy (.recovering epoch)).releases epoch = false := by
  simp [occupancy, Occupancy.holds, Occupancy.releases]

/-- The phase a roll decision above leaves the seat in (`SeatLifecycle::roll`, `Seats::roll`). -/
def RollDecision.phase : RollDecision → Nat → Phase
  | .inPlace, epoch => .serving epoch
  | .fenced, epoch => .vacant epoch
  | .lost, epoch => .vacant epoch

/-- `keepsSeat` is the roll's occupancy: only an in-place roll keeps the seat held. -/
theorem keeps_seat_is_occupancy (decision : RollDecision) (epoch : Nat) :
    keepsSeat decision = (occupancy (decision.phase epoch)).holds epoch := by
  cases decision <;> simp [keepsSeat, RollDecision.phase, occupancy, Occupancy.holds]

/-! ### Negative controls: the residency predicates before this lifecycle -/

/-- `b6d4ca691a`'s residency predicates (`active_writer`, `withdrawn_vacant`) read the serving role and the handed-off
flag, and the role is `Follower` while a writer recovers: they release a writer that `7b1fb9d5c8` retries in place. -/
def roleReleases : Phase → Nat → Bool
  | .handedOff, _ => false
  | .serving epoch, held => epoch != held
  | _, _ => true

theorem b6d4ca691a_releases_a_recovering_seat (epoch : Nat) :
    roleReleases (.recovering epoch) epoch = true ∧
      (occupancy (.recovering epoch)).releases epoch = false := by
  simp [roleReleases, occupancy, Occupancy.releases]

/-- Before `b6d4ca691a` hygiene released a held seat only once the head left its tenure: a vacated seat whose head
still named it stayed held, refusing every request without a writer. -/
def releasesBefore_b6d4ca691a (_phase : Phase) (_held : Nat) : Bool := false

theorem pre_b6d4ca691a_keeps_a_vacated_seat (epoch : Nat) :
    releasesBefore_b6d4ca691a (.vacant epoch) epoch = false ∧
      (occupancy (.vacant epoch)).releases epoch = true := ⟨rfl, rfl⟩

/-- Before this lifecycle `Seats::roll` judged a seat withdrawn only when handed off, so it rolled a vacated seat (a
fenced recovery or a failed roll open had withdrawn its writer) and failed with no writer, leaving it held. -/
def rollWithdrawnBefore : Phase → Nat → Bool
  | .handedOff, _ => true
  | _, _ => false

theorem pre_lifecycle_rolls_a_vacated_seat (epoch : Nat) :
    rollWithdrawnBefore (.vacant epoch) epoch = false ∧
      (occupancy (.vacant epoch)).holds epoch = false := ⟨rfl, rfl⟩

#print axioms roll_keeps_capability_and_stand_coherent
#print axioms won_roll_reaches_the_predecessor
#print axioms refusal_restores_the_original_capability
#print axioms a_roll_uses_the_tail_after_a_covered_drop
#print axioms head_cas_requires_current_version_and_prepared_key
#print axioms only_definite_expiry_can_retry
#print axioms unknown_is_never_retried_by_the_seat
#print axioms a_seat_resend_does_not_duplicate_a_landing
#print axioms a_won_roll_keeps_the_recovered_segment
#print axioms exclusive_roll_waits_for_every_call
#print axioms a_fresh_segment_found_during_roll_waits_for_publication
#print axioms seal_uses_the_version_naming_the_seat
#print axioms a_head_fork_after_roll_uses_the_recovered_end
#print axioms a_fence_or_unknown_drained_after_a_clear_sample_still_blocks_roll
#print axioms a_fencers_won_cas_leaves_the_roll_no_second_install
#print axioms the_fencers_end_covers_every_acknowledged_append
#print axioms the_first_certified_cas_wins_and_covers_the_acknowledged_prefix
#print axioms a_roll_losing_to_a_certified_fencer_tears_down_and_leaves_an_orphan
#print axioms different_quorums_can_recover_different_unacknowledged_tails

#print axioms failure_settles
#print axioms verdicts_follow_occupancy
#print axioms one_verdict
#print axioms recovering_is_held
#print axioms keeps_seat_is_occupancy
#print axioms b6d4ca691a_releases_a_recovering_seat
#print axioms pre_b6d4ca691a_keeps_a_vacated_seat
#print axioms pre_lifecycle_rolls_a_vacated_seat

end RTDB.Writer.SeatRoll

set_option autoImplicit false

/-!
# Schedule-general writer, publication and replay

`NativeHistory`, `NativePublication` and `Restart` follow chosen histories through
Logkeeper's ideal system. This layer quantifies over schedules instead: every
finite interleaving of transactions, flushes, publications (landed, faulted or
with a lost reply), catalog roots, register promotions, segment rolls, boundary
cuts that land or fail, interrupted appends, recovery retries, withdrawals,
parks, wakes and claims at any wall clock.

Replay is the same entry fold the writer applies to itself (`absorb`), gated by a
verifier. Completeness (`replay_total`) is therefore one obligation per appended
entry, discharged once for every event of the alphabet.

Both folds are instances of `Logkeeper.Fold`, and neither restates its checkpoint
law: the writer's execution is `Logkeeper.Fold.machine (step fx)` (law
`machine_checkpoint`), and replay is the refusing machine
`Logkeeper.Fold.machineM (admit v)` (law `machineM_checkpoint`; a refused prefix
refuses the log). The verdict a recovery retry reads is
`Logkeeper.Settlement.Verdict Kept`: no settlement yet, the claim settled with the
seat kept (`Seat::recover_append` `Recovered`), or the tenure revoked by fence
evidence; once revoked, nothing but a new claim moves the writer (`fence_final`).

`Fixes` names the behaviour of each post-Phase 16 writer fix; `fixed` is current
RTDB. Each pre-fix revision flips only the flags of its fix, and `Control` gives
a schedule on which it violates the law its fix restores. The replay fixes are
verifiers: `verifyLiveHead` (before `06a35bec38`), `verifyLiveFloor` (before
`c6204b4056`) and `verifyMaskFloor` (before `43790e6e2a`).

The writer also records each entry it appends as a native frame (`Recorder`): its
segment, position, version, kind, prior row and time, decision time and the end of
its Logkeeper packet. File publications, the dropped-sketch control and the idle
park beacon are entries of the schedule. The record is a view of the writer
(`recorderView`, `Logkeeper.Fold.Morphism.machineView`), and `NativeHistory`'s
chosen histories are recorded `Schedule` runs, not a second writer step.

Abstractions: a root is its position, its readable floor, the fold metadata
stamp it froze (transaction count, newest timed row and its time) and the end of
the oldest definition its catalog keeps (`kept`, 0 for none), which a raised floor
prunes. Equal roots are equal digests (X-1, premise ledger of `spec/rtdb.allium`).
Catalog mutations, sketch pages and time and lease floors are not modelled here;
`NativeHistory` binds them over the recorded frames. A lost reply leaves the writer recovering, and recovery settles the
interrupted claim from the log (`Seat::recover_append`, `Seat::install_settled`,
Logkeeper `Settlement.Append.settle`), so the writer goes on from what the log holds.
-/

namespace RTDB.System.Multi.Schedule

/-! ## The writer's record

What the native writer records of each appended entry (`NativeHistory` reads it as a view of a `Schedule` run,
`recorderView`): its segment, position, stream version, kind, the version and time of the newest timed decision
before it, the version it follows, its own time and the end of the Logkeeper packet it travels in. -/

inductive Table where
  | batches | receipts | deadlines | material | changes | places
  deriving DecidableEq, Repr

/-- The decisions a writer orders that carry a decision time. `claim` is a worker's claim of a task. It is never the
    writer's seat: taking the seat is `Event.claim`, a compare-and-swap of the head register that appends no record. -/
inductive Timed where
  | authorization | sibling | terminal | claim | mark
  deriving DecidableEq, Repr

/-- A transaction: the import of a stream basis, which carries no decision time, or a decision at its time. -/
inductive Decision where
  | imported
  | at (kind : Timed) (time : Nat)
  deriving DecidableEq, Repr

inductive Kind where
  | imported | authorization | sibling
  | boundary (endLsn throughTx : Nat)
  | publish (table : Table) (throughTx : Nat)
  | sketchesDropped
  | rootPublish (through frontier : Nat)
  | terminal | claim | mark
  | cut (endLsn throughTx : Nat)
  | beacon
  deriving DecidableEq, Repr

def Decision.kind : Decision → Kind
  | .imported => .imported
  | .at .authorization _ => .authorization
  | .at .sibling _ => .sibling
  | .at .terminal _ => .terminal
  | .at .claim _ => .claim
  | .at .mark _ => .mark

structure Frame where
  segment : Nat
  lsn : Nat
  version : Nat
  kind : Kind
  priorRow : Nat
  priorTime : Nat
  globalThrough : Nat
  time : Nat
  packetEnd : Nat
  deriving DecidableEq, Repr

/-- A stream imported at `offset` numbers its versions `offset` past its positions; a frame recorded at positions
    is placed in the stream by shifting every version it names. -/
def Kind.shift (offset : Nat) : Kind → Kind
  | .boundary endLsn throughTx => .boundary endLsn (throughTx + offset)
  | .publish table throughTx => .publish table (throughTx + offset)
  | .rootPublish through frontier => .rootPublish through (frontier + offset)
  | .cut endLsn throughTx => .cut endLsn (throughTx + offset)
  | k => k

def Frame.shift (offset : Nat) (f : Frame) : Frame :=
  { f with version := f.version + offset, kind := f.kind.shift offset, priorRow := f.priorRow + offset,
           globalThrough := f.globalThrough + offset }

/-- Two puts share a table and a place. A local deadline is a folded row
even without an expiry. Both keyed decisions write receipts and batch times. -/
inductive Change where
  | putAuthorization | putRecovery | armRecovery | receipt | batch
  deriving DecidableEq, Repr

def predecessorChanges : Kind → List Change
  | .authorization => [.putAuthorization, .putRecovery, .armRecovery, .receipt, .batch]
  | .sibling => [.receipt, .batch]
  | .terminal | .claim | .mark | .imported | .boundary .. | .publish ..
  | .sketchesDropped | .rootPublish .. | .cut .. | .beacon => []

def Change.tables : Change → List Table
  | .putAuthorization | .putRecovery => [.material, .places, .changes]
  | .armRecovery => [.deadlines]
  | .receipt => [.receipts]
  | .batch => [.batches]

/-- flush_cut emits the stream-local batch file first, then the nonempty
unflushed tables in TableRef order (rtdb before sys). -/
def files (frozen : List Change) : List Table :=
  let dirty := frozen.flatMap Change.tables
  [Table.batches, .receipts, .deadlines, .material, .changes, .places].filter dirty.contains

/-! ## Roots, cuts and entries -/

/-- The fold metadata a root freezes: how many transactions its image holds, and the position and time of the
    newest timed decision among them (what a successor's first frame records as its prior row and time). -/
structure Stamp where
  count : Nat
  row : Nat
  time : Nat
  deriving DecidableEq, Repr

/-- The stamp after a transaction at `position`: the count moves on every transaction, and a timed decision becomes
    the newest timed row. -/
def Stamp.after (s : Stamp) (position : Nat) : Decision → Stamp
  | .imported => { s with count := s.count + 1 }
  | .at _ time => ⟨s.count + 1, position, time⟩

/-- A root object: the position it covers, its readable floor, the fold metadata
    stamp of its image and the end of the oldest definition it keeps. -/
structure Root where
  through : Nat
  floor : Nat
  stamp : Stamp
  kept : Nat
  deriving DecidableEq, Repr

/-- A pending cut: the position its root covers, the metadata stamp it froze,
    and whether it is a boundary cut. -/
structure Cut where
  through : Nat
  stamp : Stamp
  boundary : Bool
  deriving DecidableEq, Repr

/-- Log entries. `genesis` marks a fresh segment that continues a sealed one; it
    occupies no position in the database's stream. `file` and `sketches` are the
    file publications and the dropped-sketch control of a cut, and `beacon` the
    control an idle writer orders before a park; each occupies a position and
    changes no fold metadata. `packet last` is the Logkeeper packet framing a
    replica reads with the records: the writer's next append call ends at
    `last`. Like `genesis` it occupies no position and changes no fold metadata;
    it is in the log so that a frame's packet end is log data, recomputed by
    replay (`replayed`), not writer-side state. -/
inductive Entry where
  | tx (decision : Decision)
  | cut
  | genesis
  | boundary
  | publish (root : Root)
  | file (table : Table)
  | sketches
  | beacon
  | packet (last : Nat)
  deriving DecidableEq, Repr

def Entry.isPublish : Entry → Bool
  | .publish _ => true
  | _ => false

/-- Raising the floor prunes a definition that ended below it
    (`BoundedCatalog::with_floor_raised`). -/
def prune (floor kept : Nat) : Nat := if kept < floor then 0 else kept

theorem prune_idem (f x : Nat) : prune f (prune f x) = prune f x := by
  unfold prune
  by_cases h : x < f
  · simp [h]
  · simp [h]

/-- The replay state: the last position, the live head stamp, the live readable
    floor, the applied catalog's oldest kept definition, the pending cut, the
    immutable image of the newest root, whether a boundary cut is owed, and
    whether rows wait to be frozen. -/
structure RS where
  lsn : Nat
  stamp : Stamp
  floor : Nat
  kept : Nat
  cut : Option Cut
  stored : Option Root
  owed : Bool
  dirty : Bool
  deriving DecidableEq, Repr

/-- A replica or writer opening a stored root object at a wall clock: the live
    floor advances to the clock and prunes what ended below it; the stored image
    does not change. -/
def opened (r : Root) (wall : Nat) (owed : Bool) : RS :=
  { lsn := r.through, stamp := r.stamp, floor := max r.floor wall, kept := prune (max r.floor wall) r.kept,
    cut := none, stored := some r, owed := owed, dirty := false }

def birth : Root := ⟨0, 0, ⟨0, 0, 0⟩, 0⟩

/-- The cut a publication completes (`tx/src/replay.rs`, RootPublish arm): the
    pending cut at the root's position, and only a boundary cut for a root that
    re-names the newest one. -/
def RS.pending (rs : RS) (r : Root) : Option Cut :=
  match rs.cut with
  | some c => if r.through = c.through ∧ (rs.stored ≠ some r ∨ c.boundary = true) then some c else none
  | none => none

/-- The fold metadata at the publication's cut point: the pending cut's frozen
    stamp, else the head's. -/
def RS.stampFor (rs : RS) (r : Root) : Stamp :=
  match rs.pending r with
  | some c => c.stamp
  | none => rs.stamp

def absorb (rs : RS) : Entry → RS
  | .tx d => { rs with lsn := rs.lsn + 1, stamp := rs.stamp.after (rs.lsn + 1) d, dirty := true }
  | .cut => { rs with lsn := rs.lsn + 1, cut := some ⟨rs.lsn, rs.stamp, false⟩, dirty := false }
  | .genesis => { rs with owed := true }
  | .boundary =>
    { rs with lsn := rs.lsn + 1, cut := some ⟨rs.lsn, rs.stamp, true⟩, owed := false, dirty := false }
  | .publish r =>
    { rs with lsn := rs.lsn + 1, cut := if (rs.pending r).isSome then none else rs.cut, stored := some r }
  | .file _ | .sketches | .beacon => { rs with lsn := rs.lsn + 1 }
  | .packet _ => rs

open _root_.RTDB.Writer.RootLife (precedes acceptsCoverage RootId)

/-- The publication is the next physical record and must name a preceding cut.
A duplicate observes the immutable stored root at the frozen stamp.
No catalog-edit event occurs in this alphabet. Rust additionally checks
SinceRoot.catalog and the authenticated root digest, fold and floors.
The opening's live floor and pruned catalog are never identity evidence. -/
def RS.accepts (rs : RS) (r : Root) : Bool :=
  precedes r.through (rs.lsn + 1) &&
    decide ((rs.pending r).isSome = true ∨ r.through = rs.lsn) &&
    (if rs.stored = some r then decide (r.stamp = rs.stampFor r)
     else decide (r = ⟨r.through, rs.floor, rs.stampFor r, rs.kept⟩))

/-- After replay, coverage must reference this publication's LSN.
The caller supplies the authenticated digest of the published object. -/
theorem coverage_after_publish {rs : RS} {r : Root} (accepted : rs.accepts r = true)
    (digest coveredAt : Nat) (target : RootId) (reference : Nat) :
    acceptsCoverage ⟨r.through, digest⟩ (absorb rs (.publish r)).lsn coveredAt target reference = true ↔
      (⟨r.through, digest⟩ : RootId) = target ∧ rs.lsn + 1 = reference ∧ reference < coveredAt := by
  have before : precedes r.through (rs.lsn + 1) = true := by
    cases h : precedes r.through (rs.lsn + 1) with
    | true => rfl
    | false => simp [RS.accepts, h] at accepted
  simp only [acceptsCoverage, absorb, before, Bool.true_and]
  exact decide_eq_true_iff

/-- Replay at `c6204b4056`, before `43790e6e2a`: a re-published root is compared
    modulo the live floor alone (`is_unchanged_since`), without the pruning the
    raised floor did. -/
def RS.acceptsMaskFloor (rs : RS) (r : Root) : Bool :=
  decide ((rs.pending r).isSome = true ∨ r.through = rs.lsn) &&
    (if rs.stored = some r then decide (r.stamp = rs.stampFor r ∧ r.kept = rs.kept)
     else decide (r = ⟨r.through, rs.floor, rs.stampFor r, rs.kept⟩))

/-- Replay at `83995cab00`, before `c6204b4056`: every root is checked as the
    image at its cut point under the live floor. -/
def RS.acceptsLiveFloor (rs : RS) (r : Root) : Bool :=
  decide ((rs.pending r).isSome = true ∨ r.through = rs.lsn) &&
    decide (r = ⟨r.through, rs.floor, rs.stampFor r, rs.kept⟩)

/-- Replay at `2412bb4e28`, before `06a35bec38`: a re-published root is checked
    against the live head, with no position check. -/
def RS.acceptsLiveHead (rs : RS) (r : Root) : Bool :=
  if rs.stored = some r then decide (r.stamp = rs.stamp)
  else decide ((rs.pending r).isSome = true ∨ r.through = rs.lsn) &&
    decide (r = ⟨r.through, rs.floor, rs.stampFor r, rs.kept⟩)

/-- A segment continuing a sealed one admits only its boundary cut first; this
    refusal predates every fix here. -/
def verifyWith (accepts : RS → Root → Bool) (rs : RS) : Entry → Bool
  | .tx _ | .file _ | .sketches | .beacon => !rs.owed
  | .cut => !rs.owed
  | .genesis => true
  | .boundary => true
  | .publish r => !rs.owed && accepts rs r
  | .packet _ => true

def verify (rs : RS) (e : Entry) : Bool := verifyWith RS.accepts rs e
def verifyMaskFloor (rs : RS) (e : Entry) : Bool := verifyWith RS.acceptsMaskFloor rs e
def verifyLiveFloor (rs : RS) (e : Entry) : Bool := verifyWith RS.acceptsLiveFloor rs e
def verifyLiveHead (rs : RS) (e : Entry) : Bool := verifyWith RS.acceptsLiveHead rs e

/-- One replay step: refuse (`rtdb/multi-replay`) an entry the verifier rejects, else absorb it. -/
def admit (v : RS → Entry → Bool) (rs : RS) (e : Entry) : Option RS :=
  if v rs e then some (absorb rs e) else none

/-- Physical suffix for one fresh publication, with no rival or installed
seal at that cut. The digest comes from the authenticated publication.
In tx/replay.rs RootCovered is a standalone Beacon section. Only its
validated reference licenses advancing over that frame. -/
def coveredSuffix (rs : RS) (r : Root) (digest : Nat) (first second : Decision)
    (target : RootId) (reference : Nat) : Option RS := do
  let published ← admit verify rs (.publish r)
  let between ← admit verify published (.tx first)
  if acceptsCoverage ⟨r.through, digest⟩ published.lsn (between.lsn + 1) target reference then
    let covered ← admit verify between .beacon
    admit verify covered (.tx second)
  else none

theorem coveredSuffix_positions (rs : RS) (r : Root) (digest : Nat) (first second : Decision)
    (ready : rs.owed = false) (accepted : rs.accepts r = true) :
    (coveredSuffix rs r digest first second ⟨r.through, digest⟩ (rs.lsn + 1)).map RS.lsn =
      some (rs.lsn + 4) := by
  have guardOk := (coverage_after_publish accepted digest (rs.lsn + 3)
    ⟨r.through, digest⟩ (rs.lsn + 1)).2 ⟨rfl, rfl, by omega⟩
  change acceptsCoverage ⟨r.through, digest⟩ (rs.lsn + 1) (rs.lsn + 3)
    ⟨r.through, digest⟩ (rs.lsn + 1) = true at guardOk
  simp [coveredSuffix, admit, verify, verifyWith, ready, accepted, absorb, Nat.add_assoc, guardOk]

/-- Replay is the refusing state machine of `admit` (`Logkeeper.Fold.machineM`): it refuses permanently at the
    first entry its verifier rejects, and a refused prefix refuses every extension. Its checkpoint law is
    `Logkeeper.Fold.machineM_checkpoint (admit v)`; no private induction restates it. -/
def replay (v : RS → Entry → Bool) (rs : RS) (log : List Entry) : Option RS :=
  (_root_.Logkeeper.Fold.machineM (admit v)).run log rs

theorem replay_cons (v : RS → Entry → Bool) (rs : RS) (e : Entry) (es : List Entry) :
    replay v rs (e :: es) = if v rs e then replay v (absorb rs e) es else none := by
  show (admit v rs e).bind (fun t => replay v t es) = _
  unfold admit
  cases v rs e <;> rfl

theorem replay_snoc {v : RS → Entry → Bool} {base rs : RS} {log : List Entry} {e : Entry}
    (h : replay v base log = some rs) (ok : v rs e = true) :
    replay v base (log ++ [e]) = some (absorb rs e) := by
  have split : replay v base (log ++ [e]) = (replay v base log).bind (fun t => replay v t [e]) :=
    _root_.Logkeeper.Fold.machineM_checkpoint (admit v) base log [e]
  rw [split, h]
  show replay v rs [e] = some (absorb rs e)
  rw [replay_cons, ite_eq_left ok]
  rfl

/-- Whether every continuing segment in a log opens with its boundary cut. -/
def opens : Bool → List Entry → Bool
  | _, [] => true
  | owed, e :: es =>
    match e with
    | .genesis => opens true es
    | .boundary => opens false es
    | .tx _ | .file _ | .sketches | .beacon => !owed && opens owed es
    | .cut => !owed && opens owed es
    | .publish _ => !owed && opens owed es
    | .packet _ => opens owed es

theorem owed_false_of_verify {rs : RS} {e : Entry} (ok : verify rs e = true)
    (plain : e ≠ .genesis ∧ e ≠ .boundary ∧ ∀ l, e ≠ .packet l) : rs.owed = false := by
  cases ho : rs.owed with
  | false => rfl
  | true =>
    cases e with
    | tx _ => simp [verify, verifyWith, ho] at ok
    | cut => simp [verify, verifyWith, ho] at ok
    | genesis => exact absurd rfl plain.1
    | boundary => exact absurd rfl plain.2.1
    | publish _ => simp [verify, verifyWith, ho] at ok
    | file _ => simp [verify, verifyWith, ho] at ok
    | sketches => simp [verify, verifyWith, ho] at ok
    | beacon => simp [verify, verifyWith, ho] at ok
    | packet l => exact absurd rfl (plain.2.2 l)

/-- A log replay accepts opens every continuing segment with its boundary cut. -/
theorem replay_opens : ∀ (log : List Entry) (rs r : RS), replay verify rs log = some r →
    opens rs.owed log = true
  | [], _, _, _ => rfl
  | e :: es, rs, r, h => by
    have ok : verify rs e = true := by
      by_cases v : verify rs e = true
      · exact v
      · rw [replay_cons, ite_eq_right v] at h
        cases h
    have rest : replay verify (absorb rs e) es = some r := by
      rw [replay_cons, ite_eq_left ok] at h
      exact h
    have ih := replay_opens es (absorb rs e) r rest
    cases e with
    | genesis =>
      show opens true es = true
      exact ih
    | boundary =>
      show opens false es = true
      exact ih
    | tx _ =>
      have o := owed_false_of_verify ok ⟨fun h => (nomatch h), fun h => (nomatch h), fun _ h => nomatch h⟩
      have ih' : opens rs.owed es = true := ih
      show (!rs.owed && opens rs.owed es) = true
      rw [o] at ih' ⊢
      simp [ih']
    | cut =>
      have o := owed_false_of_verify ok ⟨fun h => (nomatch h), fun h => (nomatch h), fun _ h => nomatch h⟩
      have ih' : opens rs.owed es = true := ih
      show (!rs.owed && opens rs.owed es) = true
      rw [o] at ih' ⊢
      simp [ih']
    | publish _ =>
      have o := owed_false_of_verify ok ⟨fun h => (nomatch h), fun h => (nomatch h), fun _ h => nomatch h⟩
      have ih' : opens rs.owed es = true := ih
      show (!rs.owed && opens rs.owed es) = true
      rw [o] at ih' ⊢
      simp [ih']
    | file _ =>
      have o := owed_false_of_verify ok ⟨fun h => (nomatch h), fun h => (nomatch h), fun _ h => nomatch h⟩
      have ih' : opens rs.owed es = true := ih
      show (!rs.owed && opens rs.owed es) = true
      rw [o] at ih' ⊢
      simp [ih']
    | sketches =>
      have o := owed_false_of_verify ok ⟨fun h => (nomatch h), fun h => (nomatch h), fun _ h => nomatch h⟩
      have ih' : opens rs.owed es = true := ih
      show (!rs.owed && opens rs.owed es) = true
      rw [o] at ih' ⊢
      simp [ih']
    | beacon =>
      have o := owed_false_of_verify ok ⟨fun h => (nomatch h), fun h => (nomatch h), fun _ h => nomatch h⟩
      have ih' : opens rs.owed es = true := ih
      show (!rs.owed && opens rs.owed es) = true
      rw [o] at ih' ⊢
      simp [ih']
    | packet _ =>
      show opens rs.owed es = true
      exact ih

/-! ## The writer -/

inductive Phase where
  | serving
  | recovering
  | withdrawn
  | parked
  deriving DecidableEq, Repr

/-- The one decision a settled recovery reaches: the interrupted claim is settled from the log and the seat is
    kept. How it was kept (`log::seat::Recovered::{Resumed, Rolled}`, the live path or a resealed successor) is data
    of the answer outside the order: both settle the same claim the same way, so two answers about one claim never
    join to the top. -/
inductive Kept where
  | kept
  deriving DecidableEq, Repr

/-- The outcome of one recovery attempt in the shared settlement order (`Logkeeper.Settlement.Verdict`):
    `pending` is silence (no settlement read yet, `Ok(None)` or an unknown error), `decided` settles the
    interrupted claim from the log with the seat kept, and `revoked` is positive fence evidence, which revokes the
    tenure every decision of this incarnation rests on. -/
abbrev Recovery := _root_.Logkeeper.Settlement.Verdict Kept

/-- The phase a recovering writer's retry leaves at each verdict: it waits on `pending`, serves on a decision and
    withdraws on the top. -/
def retryPhase : Recovery → Phase
  | .pending => .recovering
  | .decided _ => .serving
  | .revoked => .withdrawn

/-- The schedule alphabet. `fault` is a publication append that definitely did
    not land; `lost` one that landed with its reply lost. `roll` installs a fresh
    continuing segment on the seat and `claim` opens a root object; after any
    interleaving, `boundaryCut` lands the boundary cut either owes, or
    `boundaryFails` reports that keeping segment evidence, recovering or cutting
    it failed. `file` and `dropSketches` publish a pending cut's table file and
    its dropped-sketch control; `packet` declares that the writer's next append
    call frames `size` positions as one Logkeeper packet. -/
inductive Event where
  | tx (decision : Decision)
  | flush
  | publish (republish : Bool)
  | fault
  | lost (republish : Bool)
  | catalogRoot
  | promote (root : Root)
  | roll
  | boundaryCut
  | boundaryFails
  | interrupt
  | retry (outcome : Recovery)
  | withdraw
  | park (registered : Bool)
  | wake (wall : Nat)
  | claim (root : Root) (wall : Nat)
  | file (table : Table)
  | dropSketches
  | packet (size : Nat)
  deriving DecidableEq, Repr

/-- The behaviour each fix restores. -/
structure Fixes where
  /-- `9f760b4312`: a roll whose boundary cut fails withdraws, and the writer
      appends nothing to a continuing segment before its boundary cut. -/
  rollWithdraws : Bool
  /-- `dff60dfc7d`: every unpublished basis candidate is withheld. -/
  withholdAll : Bool
  /-- `dff60dfc7d`: a withheld cold root is replaced by an idle writer. -/
  replaceCold : Bool
  /-- `7b1fb9d5c8`: recovery retries in the background, not only before a write. -/
  backgroundRetry : Bool
  /-- `7b1fb9d5c8`: a fenced append recovery withdraws. -/
  fenceWithdraws : Bool
  /-- A lost reply is settled from the log by recovery, not taken as absence. -/
  knowsOutcome : Bool
  deriving DecidableEq, Repr

def fixed : Fixes := ⟨true, true, true, true, true, true⟩

/-! ## The recorder

The native writer records each entry it appends as a frame (`Frame`). The record is not a second writer step: it is
the frame header of the entry at the fold state before it (`RS.frame`), and the recorder's fold (`Recorder.record`)
is the writer's own entry fold `absorb` with that header appended. The writer's emission is defined through it
(`W.emit`), so its record is a view of the writer (`recorderView`, `Logkeeper.Fold.Morphism.machineView`), and a
recorded history is a run of the writer (`NativeHistory.frames`). Frames are recorded at positions: a stream imported
at an offset places them by `Frame.shift`. The record is a view of `W.emit`: under `fixed` every log entry is appended
by `W.emit` and records one frame (genesis excepted); only the `blind` pre-fix control appends a lost publication to
its log without `W.emit`, and that entry records no frame. -/

/-- The frame of an entry appended at fold state `rs` in `segment`, travelling in a Logkeeper packet that ends at
    `packet` (an entry past a declared packet travels alone). `genesis` occupies no position and records no frame. A
    file publication records the row its cut froze; every other entry the newest timed row. -/
def RS.frame (rs : RS) (segment packet : Nat) (e : Entry) : Option Frame :=
  let kind : Option Kind := match e with
    | .tx d => some d.kind
    | .cut => some (.cut rs.lsn rs.stamp.row)
    | .genesis => none
    | .boundary => some (.boundary rs.lsn rs.stamp.row)
    | .publish r => some (.rootPublish r.through r.through)
    | .file t => some (.publish t ((rs.cut.map fun c => c.stamp.row).getD rs.stamp.row))
    | .sketches => some .sketchesDropped
    | .beacon => some .beacon
    | .packet _ => none
  let time : Nat := match e with
    | .tx (.at _ t) => t
    | _ => rs.stamp.time
  kind.map fun k =>
    ⟨segment, rs.lsn + 1, rs.lsn + 1, k, rs.stamp.row, rs.stamp.time, rs.lsn, time, max packet (rs.lsn + 1)⟩

/-- What the writer records: its fold, its segment, the end of the packet it is filling and its frames. -/
structure Recorder where
  rs : RS
  segment : Nat
  packet : Nat
  frames : List Frame
  deriving DecidableEq

/-- The recorder's fold: the writer's entry fold, with the entry's frame appended; a fresh continuing segment moves
    the segment, and a packet framing moves the packet end. -/
def Recorder.record (r : Recorder) (e : Entry) : Recorder :=
  { rs := absorb r.rs e
    segment := match e with
      | .genesis => r.segment + 1
      | _ => r.segment
    packet := match e with
      | .packet last => last
      | _ => r.packet
    frames := r.frames ++ (r.rs.frame r.segment r.packet e).toList }

/-- The writer: the recorder at its incarnation's opening, whose fold replicas replay from (`base`), its own fold (`rs`),
    what it appended since (`log`), its seat, whether a boundary cut is owed
    and in flight (`rolling`), the opened root, the roots whose publications
    landed, the register's published roots and the incarnation's withheld roots. -/
structure W where
  base : Recorder
  rs : RS
  log : List Entry
  segment : Nat
  packet : Nat
  frames : List Frame
  phase : Phase
  rolling : Bool
  armed : Bool
  fenced : Bool
  opening : Root
  retained : List Root
  register : List Root
  withheld : List Root
  parked : Option Root

def init : W :=
  { base := ⟨opened birth 0 false, 1, 0, []⟩, rs := opened birth 0 false, log := [], segment := 1, packet := 0, frames := [],
    phase := .serving, rolling := false, armed := false, fenced := false, opening := birth, retained := [],
    register := [birth], withheld := [], parked := none }

def W.recorder (w : W) : Recorder := ⟨w.rs, w.segment, w.packet, w.frames⟩

/-- The writer appends an entry: its fold and record move by the recorder's fold, and its log grows by the entry. -/
def W.emit (w : W) (e : Entry) : W :=
  let r := w.recorder.record e
  { w with rs := r.rs, log := w.log ++ [e], segment := r.segment, packet := r.packet, frames := r.frames }

/-- The record is a view of the writer: each append moves the writer's record exactly as the recorder's fold moves
    it. The obligation of `Logkeeper.Fold.Morphism.machineView` holds by definition, because the writer has no other
    way to record. -/
def recorderView :
    _root_.Logkeeper.Fold.Morphism (_root_.Logkeeper.Fold.machine W.emit)
      (_root_.Logkeeper.Fold.machine Recorder.record) :=
  _root_.Logkeeper.Fold.Morphism.machineView W.emit Recorder.record (fun e => [e]) W.recorder (fun _ _ => rfl)

/-- `Logkeeper.Fold.Morphism.machine_view` for the recorder: recording the writer's appends one by one and folding
    the recorder over the appended entries record the same frames, from every writer state. -/
theorem recorded (w : W) (log : List Entry) :
    (log.foldl W.emit w).recorder = log.foldl Recorder.record w.recorder := by
  have h := _root_.Logkeeper.Fold.Morphism.machine_view W.emit Recorder.record (fun e => [e]) W.recorder
    (fun _ _ => rfl) w log
  rwa [List.flatMap_singleton'] at h

/-- The append guard (`Authority`, `writer/pipeline/writer/append.rs`): a seated
    writer appends, and since `9f760b4312` never to a continuing segment before
    its boundary cut. -/
abbrev canAppend (fx : Fixes) (w : W) : Prop :=
  w.phase = .serving ∧ (w.rs.owed = false ∨ fx.rollWithdraws = false)

/-- The image at a cut point under the live floor. -/
def RS.fresh (rs : RS) (c : Cut) : Root := ⟨c.through, rs.floor, c.stamp, rs.kept⟩

/-- The root a writer names for a pending cut. It may re-name the newest root at
    a boundary cut whose image is that root's (`names_newest_root`, since Phase 21
    lane 11 a fold of the records applied since the root), or name a fresh image; which one is
    writer policy, so both are schedules. -/
def RS.rootFor (rs : RS) (c : Cut) (republish : Bool) : Root :=
  match rs.stored with
  | some s =>
    if republish = true ∧ c.boundary = true ∧ s.through = c.through ∧ s.stamp = c.stamp then s
    else rs.fresh c
  | none => rs.fresh c

/-- The image at the head: a catalog-only or parked root. -/
def RS.current (rs : RS) : Root := ⟨rs.lsn, rs.floor, rs.stamp, rs.kept⟩

/-- Before `dff60dfc7d`: withholding is rebuilt from the newest root alone. -/
def W.newestWithheld (w : W) : List Root :=
  match w.rs.stored with
  | some n => if n ∈ w.withheld then [n] else []
  | none => []

/-- A publication that landed: the root is withheld before the append and is a
    basis candidate after it. -/
def W.lands (fx : Fixes) (w : W) (r : Root) : W :=
  { w.emit (.publish r) with
    retained := w.retained ++ [r],
    withheld := (if fx.withholdAll = true then w.withheld else w.newestWithheld) ++ [r] }

def W.onTx (fx : Fixes) (w : W) (d : Decision) : W :=
  if canAppend fx w then w.emit (.tx d)
  else if w.phase = .recovering then { w with armed := true }
  else w

/-- A pending cut's table file or dropped-sketch control (`flush_cut`): appended by a seated writer between the cut
    and its root publication. -/
def W.onControl (fx : Fixes) (w : W) (e : Entry) : W :=
  if canAppend fx w ∧ w.rs.cut.isSome = true then w.emit e else w

/-- A seated writer frames its next append call as one packet of `size` positions: the framing is in the log. -/
def W.onPacket (w : W) (size : Nat) : W :=
  if w.phase = .serving then w.emit (.packet (w.rs.lsn + size)) else w

def W.onFlush (fx : Fixes) (w : W) : W :=
  if canAppend fx w ∧ w.rs.cut = none ∧ w.rs.dirty = true then w.emit .cut else w

def W.onPublish (fx : Fixes) (w : W) (republish : Bool) : W :=
  match w.rs.cut with
  | some c => if canAppend fx w then w.lands fx (w.rs.rootFor c republish) else w
  | none => w

/-- A publication that landed with its reply lost. A writer that knows the
    outcome recovers and settles the claim from the log; one that takes it as
    absent goes on serving with the cut still pending. -/
def W.onLost (fx : Fixes) (w : W) (republish : Bool) : W :=
  match w.rs.cut with
  | some c =>
    if canAppend fx w then
      if fx.knowsOutcome = true then
        { w.lands fx (w.rs.rootFor c republish) with phase := .recovering, armed := fx.backgroundRetry }
      else { w with log := w.log ++ [Entry.publish (w.rs.rootFor c republish)] }
    else w
  | none => w

/-- Lost acknowledgement changes the recovery obligation, never the committed
projection. The statement includes the case where the handler refused to send. -/
theorem lost_projection (w : W) (republish : Bool) :
    (w.onLost fixed republish).recorder = (w.onPublish fixed republish).recorder ∧
    (w.onLost fixed republish).log = (w.onPublish fixed republish).log := by
  unfold W.onLost W.onPublish
  cases h : w.rs.cut with
  | none => exact ⟨rfl, rfl⟩
  | some c =>
    by_cases allowed : canAppend fixed w
    · simp only [ite_eq_left allowed] <;> exact ⟨rfl, rfl⟩
    · simp [allowed]

/-- `FlushWriter::catalog_due` with no rows waiting: the newest root is withheld
    or the head moved past it. Before `dff60dfc7d` a withheld root counted only
    once a publication had replayed since the opening. -/
def W.catalogDue (fx : Fixes) (w : W) : Bool :=
  match w.rs.stored with
  | some s => decide (s.stamp ≠ w.rs.stamp) ||
      (decide (s ∈ w.withheld) && (fx.replaceCold || w.log.any Entry.isPublish))
  | none => true

def W.onCatalogRoot (fx : Fixes) (w : W) : W :=
  if canAppend fx w ∧ w.rs.cut = none ∧ w.rs.dirty = false ∧ w.catalogDue fx = true then
    w.lands fx w.rs.current
  else w

/-- A successful register answer for that exact identity publishes it and clears
    its withholding. -/
def W.promoteOn (w : W) (r : Root) : W :=
  { w with register := r :: w.register, withheld := w.withheld.filter (fun x => decide (x ≠ r)) }

def W.onPromote (w : W) (r : Root) : W :=
  if w.phase = .serving ∧ r ∈ w.retained then w.promoteOn r else w

/-- `SeatLifecycle::roll`: the fresh continuing segment is installed on the seat
    before its boundary cut is appended, and other events may run in between. -/
def W.onRoll (fx : Fixes) (w : W) : W :=
  if canAppend fx w ∧ w.rolling = false then { w.emit .genesis with rolling := true } else w

def W.onBoundaryCut (w : W) : W :=
  if w.phase = .serving ∧ w.rolling = true then { w.emit .boundary with rolling := false } else w

/-- Keeping segment evidence, recovering or cutting the owed boundary failed.
    Since `9f760b4312` the writer withdraws; a claim that cannot cut its boundary
    never serves. -/
def W.onBoundaryFails (fx : Fixes) (w : W) : W :=
  if w.phase = .serving ∧ w.rolling = true then
    if fx.rollWithdraws = true ∨ w.log.isEmpty = true then
      { w with phase := .withdrawn, armed := false, rolling := false }
    else { w with rolling := false }
  else w

def W.onInterrupt (fx : Fixes) (w : W) : W :=
  if canAppend fx w then { w with phase := .recovering, armed := fx.backgroundRetry } else w

/-- A retry fires only when armed; before `7b1fb9d5c8` only a client write arms it. -/
def W.onRetry (fx : Fixes) (w : W) : Recovery → W
  | .decided _ =>
    if w.phase = .recovering ∧ w.armed = true then { w with phase := .serving, armed := false } else w
  | .pending =>
    if w.phase = .recovering ∧ w.armed = true then { w with armed := fx.backgroundRetry } else w
  | .revoked =>
    if w.phase = .recovering ∧ w.armed = true then
      if fx.fenceWithdraws = true then { w with phase := .withdrawn, armed := false, fenced := true }
      else { w with fenced := true, armed := fx.backgroundRetry }
    else w

def W.onWithdraw (w : W) : W :=
  if w.phase = .serving ∨ w.phase = .recovering then
    { w with phase := .withdrawn, armed := false, rolling := false }
  else w

def W.parkOn (w : W) (r : Root) (registered : Bool) : W :=
  if registered = true then { w.promoteOn r with phase := .parked, parked := some r }
  else { w with phase := .parked, parked := some r }

/-- `park_cold`'s beacon: a writer whose head is still the position it opened at holds an empty segment, whose
    fence Logkeeper does not take as a parked basis, so it orders a beacon first and the parked root lies in the
    segment it seals (`ContinuingRecord::Beacon`). -/
def W.beaconed (w : W) : W :=
  if w.rs.lsn = w.opening.through then w.emit .beacon else w

/-- A park (`park_cold`) cuts the root exact at the head and seals the segment cold on it: it appends no
    publication, so the parked root covers the head's own position (after the beacon of an idle writer), as the
    native cold seal does at the replacement root's position (`NativeHistory.Alt.cold`, placed by
    `Chosen.Alternate.parked_placed`). The register answer is its own interruption point
    (`NativePublication.Park.transition`): between the seal and that answer the Cold head has no registered
    winner. -/
def W.onPark (fx : Fixes) (w : W) (registered : Bool) : W :=
  if canAppend fx w ∧ w.rs.cut = none ∧ w.rs.dirty = false then
    w.beaconed.parkOn w.beaconed.rs.current registered
  else w

/-- `WriterCore::withhold_unpublished_root`: the incarnation withholds every
    unpublished candidate; before `dff60dfc7d`, only the opened root. -/
def W.claimWithheld (fx : Fixes) (w : W) (r : Root) : List Root :=
  if fx.withholdAll = true then (r :: w.retained).filter (fun x => decide (x ∉ w.register))
  else if r ∈ w.register then [] else [r]

def W.reopen (fx : Fixes) (w : W) (r : Root) (o : RS) (rolling : Bool) : W :=
  { w with
    base := ⟨o, w.segment + 1, w.packet, w.frames⟩, rs := o, log := [], segment := w.segment + 1, phase := .serving, rolling := rolling, armed := false,
    fenced := false, opening := r, parked := none, withheld := w.claimWithheld fx r }

/-- A wake opens the parked root; the parked segment owes no boundary cut. The
    Cold head it woke from is the root's publication evidence: `start_writer`
    registers it (`RootAddition::Woken`) and `withhold_unpublished_root` withholds
    nothing for it. -/
def W.onWake (fx : Fixes) (w : W) (wall : Nat) : W :=
  match w.parked with
  | some p =>
    if w.phase = .parked then ({ w with register := p :: w.register }).reopen fx p (opened p wall false) false
    else w
  | none => w

/-- A claim (or takeover) opens any root object at a wall clock and owes its
    boundary cut before any other append. -/
def W.onClaim (fx : Fixes) (w : W) (r : Root) (wall : Nat) : W :=
  w.reopen fx r (opened r wall true) true

def step (fx : Fixes) (w : W) : Event → W
  | .tx d => w.onTx fx d
  | .flush => w.onFlush fx
  | .publish republish => w.onPublish fx republish
  | .fault => w
  | .lost republish => w.onLost fx republish
  | .catalogRoot => w.onCatalogRoot fx
  | .promote r => w.onPromote r
  | .roll => w.onRoll fx
  | .boundaryCut => w.onBoundaryCut
  | .boundaryFails => w.onBoundaryFails fx
  | .interrupt => w.onInterrupt fx
  | .retry outcome => w.onRetry fx outcome
  | .withdraw => w.onWithdraw
  | .park registered => w.onPark fx registered
  | .wake wall => w.onWake fx wall
  | .claim r wall => w.onClaim fx r wall
  | .file t => w.onControl fx (.file t)
  | .dropSketches => w.onControl fx .sketches
  | .packet size => w.onPacket size

/-- Executing a schedule is the run of the writer's state machine, `Logkeeper.Fold.machine (step fx)`; its
    checkpoint law is `Logkeeper.Fold.machine_checkpoint (step fx)`. -/
def exec (fx : Fixes) (w : W) (es : List Event) : W := (_root_.Logkeeper.Fold.machine (step fx)).run es w

def Reachable (fx : Fixes) (w : W) : Prop := ∃ es, exec fx init es = w

/-- The basis candidates a fork, job or handover may select: the opened root and
    every root whose publication landed (`ForkHistory::newest_retained`). -/
def Candidates (w : W) : List Root := w.opening :: w.retained

/-! ## Invariants -/

structure Good (rs : RS) : Prop where
  stored : ∀ s, rs.stored = some s → s.through ≤ rs.lsn
  dirty : ∀ s, rs.stored = some s → rs.dirty = true → s.through < rs.lsn
  cut : ∀ c, rs.cut = some c → c.through < rs.lsn
  ordinary : ∀ c s, rs.cut = some c → c.boundary = false → rs.stored = some s → s.through < c.through
  kept : prune rs.floor rs.kept = rs.kept

/-- A free writer: serving with no boundary cut in flight, or recovering. -/
abbrev Free (w : W) : Prop := (w.phase = .serving ∧ w.rolling = false) ∨ w.phase = .recovering

structure Inv (w : W) : Prop where
  replays : replay verify w.base.rs w.log = some w.rs
  good : Good w.rs
  seated : Free w → w.rs.owed = false
  withheld : ∀ x, x ∈ Candidates w → x ∈ w.register ∨ x ∈ w.withheld
  armed : w.phase = .recovering → w.armed = true
  fenced : w.fenced = true → w.phase = .withdrawn

theorem good_opened (r : Root) (wall : Nat) (owed : Bool) : Good (opened r wall owed) where
  stored := fun s h => by
    have e : r = s := Option.some.inj h
    rw [← e]
    exact Nat.le_refl r.through
  dirty := fun _ _ h => nomatch h
  cut := fun _ h => nomatch h
  ordinary := fun _ _ h => nomatch h
  kept := prune_idem (max r.floor wall) r.kept

theorem good_tx {rs : RS} (g : Good rs) (d : Decision) : Good (absorb rs (.tx d)) where
  stored := fun s h => by
    have := g.stored s h
    show s.through ≤ rs.lsn + 1
    omega
  dirty := fun s h _ => by
    have := g.stored s h
    show s.through < rs.lsn + 1
    omega
  cut := fun c h => by
    have := g.cut c h
    show c.through < rs.lsn + 1
    omega
  ordinary := fun c s h b h' => g.ordinary c s h b h'
  kept := g.kept

theorem good_cut {rs : RS} (g : Good rs) (d : rs.dirty = true) : Good (absorb rs .cut) where
  stored := fun s h => by
    have := g.stored s h
    show s.through ≤ rs.lsn + 1
    omega
  dirty := fun _ _ h => nomatch h
  cut := fun c h => by
    have e : (⟨rs.lsn, rs.stamp, false⟩ : Cut) = c := Option.some.inj h
    rw [← e]
    show rs.lsn < rs.lsn + 1
    omega
  ordinary := fun c s h _ h' => by
    have e : (⟨rs.lsn, rs.stamp, false⟩ : Cut) = c := Option.some.inj h
    rw [← e]
    exact g.dirty s h' d
  kept := g.kept

/-- A control entry (a table file, the dropped-sketch control or a beacon) only moves the position. -/
theorem good_control {rs : RS} (g : Good rs) {e : Entry} (k : e = .sketches ∨ e = .beacon ∨ ∃ t, e = .file t) :
    Good (absorb rs e) := by
  have lsn : absorb rs e = { rs with lsn := rs.lsn + 1 } := by
    rcases k with rfl | rfl | ⟨t, rfl⟩ <;> rfl
  rw [lsn]
  exact
    { stored := fun s h => by
        have := g.stored s h
        show s.through ≤ rs.lsn + 1
        omega
      dirty := fun s h _ => by
        have := g.stored s h
        show s.through < rs.lsn + 1
        omega
      cut := fun c h => by
        have := g.cut c h
        show c.through < rs.lsn + 1
        omega
      ordinary := fun c s h b h' => g.ordinary c s h b h'
      kept := g.kept }

theorem good_genesis {rs : RS} (g : Good rs) : Good (absorb rs .genesis) :=
  ⟨g.stored, g.dirty, g.cut, g.ordinary, g.kept⟩

theorem good_boundary {rs : RS} (g : Good rs) : Good (absorb rs .boundary) where
  stored := fun s h => by
    have := g.stored s h
    show s.through ≤ rs.lsn + 1
    omega
  dirty := fun _ _ h => nomatch h
  cut := fun c h => by
    have e : (⟨rs.lsn, rs.stamp, true⟩ : Cut) = c := Option.some.inj h
    rw [← e]
    show rs.lsn < rs.lsn + 1
    omega
  ordinary := fun c _ h b _ => by
    have e : (⟨rs.lsn, rs.stamp, true⟩ : Cut) = c := Option.some.inj h
    rw [← e] at b
    nomatch b
  kept := g.kept

theorem absorb_publish_cut {rs : RS} {r : Root} {c : Cut} (p : rs.pending r = some c) :
    (absorb rs (.publish r)).cut = none := by
  simp [absorb, p]

theorem pending_none {rs : RS} {r : Root} (hc : rs.cut = none) : rs.pending r = none := by
  simp [RS.pending, hc]

theorem absorb_cutless_cut {rs : RS} {r : Root} (hc : rs.cut = none) :
    (absorb rs (.publish r)).cut = none := by
  simp [absorb, pending_none hc, hc]

theorem good_publish {rs : RS} {r : Root} {c : Cut} (g : Good rs) (hc : rs.cut = some c)
    (p : rs.pending r = some c) (through : r.through = c.through) :
    Good (absorb rs (.publish r)) where
  stored := fun s h => by
    have e : r = s := Option.some.inj h
    rw [← e]
    have := g.cut c hc
    show r.through ≤ rs.lsn + 1
    rw [through]
    omega
  dirty := fun s h _ => by
    have e : r = s := Option.some.inj h
    rw [← e]
    have := g.cut c hc
    show r.through < rs.lsn + 1
    rw [through]
    omega
  cut := fun _ h => by
    rw [absorb_publish_cut p] at h
    nomatch h
  ordinary := fun _ _ h _ _ => by
    rw [absorb_publish_cut p] at h
    nomatch h
  kept := g.kept

theorem good_cutless {rs : RS} (g : Good rs) (hc : rs.cut = none) :
    Good (absorb rs (.publish rs.current)) where
  stored := fun s h => by
    have e : rs.current = s := Option.some.inj h
    rw [← e]
    show rs.lsn ≤ rs.lsn + 1
    omega
  dirty := fun s h _ => by
    have e : rs.current = s := Option.some.inj h
    rw [← e]
    show rs.lsn < rs.lsn + 1
    omega
  cut := fun _ h => by
    rw [absorb_cutless_cut hc] at h
    nomatch h
  ordinary := fun _ _ h _ _ => by
    rw [absorb_cutless_cut hc] at h
    nomatch h
  kept := g.kept

/-! ## Every writer choice at a pending cut passes replay -/

/-- The two roots a writer can name for a pending cut. -/
inductive Named (rs : RS) (c : Cut) : Root → Prop where
  | fresh : Named rs c (rs.fresh c)
  | again (s : Root) (stored : rs.stored = some s) (boundary : c.boundary = true)
      (through : s.through = c.through) (stamp : s.stamp = c.stamp) : Named rs c s

theorem Named.through_eq {rs : RS} {c : Cut} {r : Root} (n : Named rs c r) : r.through = c.through := by
  cases n with
  | fresh => rfl
  | again _ _ _ through _ => exact through

theorem Named.stamp_eq {rs : RS} {c : Cut} {r : Root} (n : Named rs c r) : r.stamp = c.stamp := by
  cases n with
  | fresh => rfl
  | again _ _ _ _ stamp => exact stamp

theorem rootFor_named (rs : RS) (c : Cut) (rp : Bool) : Named rs c (rs.rootFor c rp) := by
  unfold RS.rootFor
  cases hs : rs.stored with
  | none => exact Named.fresh
  | some s =>
    show Named rs c
      (if rp = true ∧ c.boundary = true ∧ s.through = c.through ∧ s.stamp = c.stamp then s else rs.fresh c)
    by_cases g : rp = true ∧ c.boundary = true ∧ s.through = c.through ∧ s.stamp = c.stamp
    · rw [ite_eq_left g]
      exact Named.again s hs g.2.1 g.2.2.1 g.2.2.2
    · rw [ite_eq_right g]
      exact Named.fresh

theorem pending_named {rs : RS} {c : Cut} {r : Root} (g : Good rs) (hc : rs.cut = some c)
    (n : Named rs c r) : rs.pending r = some c := by
  have h : r.through = c.through ∧ (rs.stored ≠ some r ∨ c.boundary = true) := by
    cases n with
    | fresh =>
      refine ⟨rfl, ?_⟩
      cases hb : c.boundary with
      | false => exact Or.inl (fun hs => Nat.lt_irrefl c.through (g.ordinary c _ hc hb hs))
      | true => exact Or.inr rfl
    | again _ _ boundary through _ => exact ⟨through, Or.inr boundary⟩
  unfold RS.pending
  rw [hc]
  show (if r.through = c.through ∧ (rs.stored ≠ some r ∨ c.boundary = true) then some c else none) = some c
  exact ite_eq_left h

theorem stampFor_pending {rs : RS} {r : Root} {c : Cut} (p : rs.pending r = some c) :
    rs.stampFor r = c.stamp := by
  simp [RS.stampFor, p]

/-- Histories 1a, 1b and 1c: whichever root the writer names for the pending cut,
    after any transactions and at any opening floor, replay accepts it. -/
theorem verify_named {rs : RS} {c : Cut} {r : Root} (g : Good rs) (hc : rs.cut = some c)
    (o : rs.owed = false) (n : Named rs c r) : verify rs (.publish r) = true := by
  have p := pending_named g hc n
  have sf := stampFor_pending p
  have st := n.stamp_eq
  have before : precedes r.through (rs.lsn + 1) = true := by
    rw [n.through_eq]
    exact decide_eq_true (Nat.lt_succ_of_lt (g.cut c hc))
  show (!rs.owed && RS.accepts rs r) = true
  unfold RS.accepts
  rw [o, p, sf, before]
  by_cases hs : rs.stored = some r
  · rw [ite_eq_left hs]
    simp [st]
  · rw [ite_eq_right hs]
    cases n with
    | fresh => simp [RS.fresh]
    | again _ stored _ _ _ => exact absurd stored hs

theorem verify_cutless {rs : RS} (hc : rs.cut = none) (o : rs.owed = false) :
    verify rs (.publish rs.current) = true := by
  have p : rs.pending rs.current = none := pending_none hc
  have sf : rs.stampFor rs.current = rs.stamp := by
    simp [RS.stampFor, p]
  show (!rs.owed && RS.accepts rs rs.current) = true
  unfold RS.accepts
  rw [o, p, sf]
  by_cases hs : rs.stored = some rs.current
  · rw [ite_eq_left hs]
    simp [RS.current, precedes]
  · rw [ite_eq_right hs]
    simp [RS.current, precedes]

theorem verify_tx {rs : RS} (o : rs.owed = false) (d : Decision) : verify rs (.tx d) = true := by
  simp [verify, verifyWith, o]

theorem verify_control {rs : RS} (o : rs.owed = false) {e : Entry}
    (k : e = .sketches ∨ e = .beacon ∨ ∃ t, e = .file t) : verify rs e = true := by
  rcases k with rfl | rfl | ⟨t, rfl⟩ <;> simp [verify, verifyWith, o]

theorem verify_cut {rs : RS} (o : rs.owed = false) : verify rs .cut = true := by
  simp [verify, verifyWith, o]

/-! ## Each event preserves the invariant -/

theorem appends {w : W} (a : canAppend fixed w) : w.phase = .serving ∧ w.rs.owed = false := by
  have a' : w.phase = .serving ∧ (w.rs.owed = false ∨ fixed.rollWithdraws = false) := a
  exact ⟨a'.1, a'.2.resolve_right (fun h => nomatch h)⟩

theorem not_free {w : W} (h : w.phase = .withdrawn ∨ w.phase = .parked) : ¬ Free w := by
  intro f
  rcases f with ⟨s, _⟩ | s <;> rcases h with h | h <;> exact nomatch h.symm.trans s

theorem rolling_not_free {w : W} (s : w.phase = .serving) (r : w.rolling = true) : ¬ Free w := by
  intro f
  rcases f with ⟨_, f⟩ | f
  · exact nomatch r.symm.trans f
  · exact nomatch s.symm.trans f

theorem inv_emit {w : W} {e : Entry} (I : Inv w) (ok : verify w.rs e = true)
    (g : Good (absorb w.rs e)) (o : Free w → (absorb w.rs e).owed = false) : Inv (w.emit e) :=
  ⟨replay_snoc I.replays ok, g, o, I.withheld, I.armed, I.fenced⟩

theorem cover_append {cands reg held : List Root} {r : Root}
    (h : ∀ x, x ∈ cands → x ∈ reg ∨ x ∈ held) :
    ∀ x, x ∈ cands ++ [r] → x ∈ reg ∨ x ∈ held ++ [r] := by
  intro x hx
  rcases List.mem_append.mp hx with hx | hx
  · rcases h x hx with h' | h'
    · exact Or.inl h'
    · exact Or.inr (List.mem_append.mpr (Or.inl h'))
  · exact Or.inr (List.mem_append.mpr (Or.inr hx))

theorem cover_promote {cands reg held : List Root} {r : Root}
    (h : ∀ x, x ∈ cands → x ∈ reg ∨ x ∈ held) :
    ∀ x, x ∈ cands → x ∈ r :: reg ∨ x ∈ held.filter (fun y => decide (y ≠ r)) := by
  intro x hx
  by_cases e : x = r
  · rw [e]
    exact Or.inl List.mem_cons_self
  · rcases h x hx with h' | h'
    · exact Or.inl (List.mem_cons_of_mem r h')
    · exact Or.inr (List.mem_filter.mpr ⟨h', decide_eq_true e⟩)

theorem cover_claim {w : W} {r : Root} :
    ∀ x, x ∈ r :: w.retained → x ∈ w.register ∨ x ∈ w.claimWithheld fixed r := by
  intro x hx
  have e : w.claimWithheld fixed r = (r :: w.retained).filter (fun y => decide (y ∉ w.register)) := rfl
  rw [e]
  by_cases m : x ∈ w.register
  · exact Or.inl m
  · exact Or.inr (List.mem_filter.mpr ⟨hx, decide_eq_true m⟩)

/-- A landed publication the writer appends for itself. -/
theorem inv_lands {w : W} {r : Root} (I : Inv w) (o : w.rs.owed = false)
    (ok : verify w.rs (.publish r) = true) (g : Good (absorb w.rs (.publish r))) :
    Inv (w.lands fixed r) :=
  ⟨replay_snoc I.replays ok, g, fun _ => o,
    cover_append (cands := Candidates w) (reg := w.register) (held := w.withheld) (r := r) I.withheld,
    I.armed, I.fenced⟩

theorem inv_named {w : W} {c : Cut} (I : Inv w) (o : w.rs.owed = false) (hc : w.rs.cut = some c)
    (rp : Bool) : Inv (w.lands fixed (w.rs.rootFor c rp)) :=
  have n := rootFor_named w.rs c rp
  inv_lands I o (verify_named I.good hc o n) (good_publish I.good hc (pending_named I.good hc n) n.through_eq)

theorem inv_tx {w : W} (I : Inv w) (d : Decision) : Inv (w.onTx fixed d) := by
  unfold W.onTx
  by_cases a : canAppend fixed w
  · rw [ite_eq_left a]
    have o := (appends a).2
    exact inv_emit I (verify_tx o d) (good_tx I.good d) (fun _ => o)
  · rw [ite_eq_right a]
    by_cases r : w.phase = .recovering
    · rw [ite_eq_left r]
      exact ⟨I.replays, I.good, I.seated, I.withheld, fun _ => rfl, I.fenced⟩
    · rw [ite_eq_right r]
      exact I

theorem inv_control {w : W} (I : Inv w) {e : Entry} (k : e = .sketches ∨ e = .beacon ∨ ∃ t, e = .file t) :
    Inv (w.onControl fixed e) := by
  unfold W.onControl
  by_cases a : canAppend fixed w ∧ w.rs.cut.isSome = true
  · rw [ite_eq_left a]
    have o := (appends a.1).2
    have same : (absorb w.rs e).owed = w.rs.owed := by
      rcases k with rfl | rfl | ⟨t, rfl⟩ <;> rfl
    exact inv_emit I (verify_control o k) (good_control I.good k) (fun _ => same.trans o)
  · rw [ite_eq_right a]
    exact I

theorem inv_packet {w : W} (I : Inv w) (size : Nat) : Inv (w.onPacket size) := by
  unfold W.onPacket
  by_cases a : w.phase = .serving
  · rw [ite_eq_left a]
    exact inv_emit I rfl I.good I.seated
  · rw [ite_eq_right a]
    exact I

theorem inv_flush {w : W} (I : Inv w) : Inv (w.onFlush fixed) := by
  unfold W.onFlush
  by_cases a : canAppend fixed w ∧ w.rs.cut = none ∧ w.rs.dirty = true
  · rw [ite_eq_left a]
    have o := (appends a.1).2
    exact inv_emit I (verify_cut o) (good_cut I.good a.2.2) (fun _ => o)
  · rw [ite_eq_right a]
    exact I

theorem inv_publish {w : W} (I : Inv w) (rp : Bool) : Inv (w.onPublish fixed rp) := by
  unfold W.onPublish
  cases hc : w.rs.cut with
  | none => exact I
  | some c =>
    show Inv (if canAppend fixed w then w.lands fixed (w.rs.rootFor c rp) else w)
    by_cases a : canAppend fixed w
    · rw [ite_eq_left a]
      exact inv_named I (appends a).2 hc rp
    · rw [ite_eq_right a]
      exact I

theorem inv_lost {w : W} (I : Inv w) (rp : Bool) : Inv (w.onLost fixed rp) := by
  unfold W.onLost
  cases hc : w.rs.cut with
  | none => exact I
  | some c =>
    show Inv (if canAppend fixed w then
      (if fixed.knowsOutcome = true then
        { w.lands fixed (w.rs.rootFor c rp) with phase := .recovering, armed := fixed.backgroundRetry }
       else { w with log := w.log ++ [Entry.publish (w.rs.rootFor c rp)] }) else w)
    by_cases a : canAppend fixed w
    · rw [ite_eq_left a]
      show Inv { w.lands fixed (w.rs.rootFor c rp) with phase := .recovering, armed := fixed.backgroundRetry }
      have sv := appends a
      have L := inv_named I sv.2 hc rp
      exact ⟨L.replays, L.good, fun _ => sv.2, L.withheld, fun _ => rfl,
        fun h => nomatch sv.1.symm.trans (I.fenced h)⟩
    · rw [ite_eq_right a]
      exact I

theorem inv_catalogRoot {w : W} (I : Inv w) : Inv (w.onCatalogRoot fixed) := by
  unfold W.onCatalogRoot
  by_cases a : canAppend fixed w ∧ w.rs.cut = none ∧ w.rs.dirty = false ∧ w.catalogDue fixed = true
  · rw [ite_eq_left a]
    have o := (appends a.1).2
    exact inv_lands I o (verify_cutless a.2.1 o) (good_cutless I.good a.2.1)
  · rw [ite_eq_right a]
    exact I

theorem inv_promoteOn {w : W} (I : Inv w) (r : Root) : Inv (w.promoteOn r) :=
  ⟨I.replays, I.good, I.seated,
    cover_promote (cands := Candidates w) (reg := w.register) (held := w.withheld) (r := r) I.withheld,
    I.armed, I.fenced⟩

theorem inv_promote {w : W} (I : Inv w) (r : Root) : Inv (w.onPromote r) := by
  unfold W.onPromote
  by_cases a : w.phase = .serving ∧ r ∈ w.retained
  · rw [ite_eq_left a]
    exact inv_promoteOn I r
  · rw [ite_eq_right a]
    exact I

theorem inv_roll {w : W} (I : Inv w) : Inv (w.onRoll fixed) := by
  unfold W.onRoll
  by_cases a : canAppend fixed w ∧ w.rolling = false
  · rw [ite_eq_left a]
    have sv := appends a.1
    exact ⟨replay_snoc (e := Entry.genesis) I.replays rfl, good_genesis I.good,
      fun f => absurd f (rolling_not_free sv.1 rfl), I.withheld, fun h => (nomatch sv.1.symm.trans h),
      fun h => nomatch sv.1.symm.trans (I.fenced h)⟩
  · rw [ite_eq_right a]
    exact I

theorem inv_boundaryCut {w : W} (I : Inv w) : Inv w.onBoundaryCut := by
  unfold W.onBoundaryCut
  by_cases a : w.phase = .serving ∧ w.rolling = true
  · rw [ite_eq_left a]
    exact ⟨replay_snoc (e := Entry.boundary) I.replays rfl, good_boundary I.good, fun _ => rfl,
      I.withheld, I.armed, I.fenced⟩
  · rw [ite_eq_right a]
    exact I

theorem inv_boundaryFails {w : W} (I : Inv w) : Inv (w.onBoundaryFails fixed) := by
  unfold W.onBoundaryFails
  by_cases a : w.phase = .serving ∧ w.rolling = true
  · rw [ite_eq_left a]
    show Inv { w with phase := .withdrawn, armed := false, rolling := false }
    exact ⟨I.replays, I.good, fun f => absurd f (not_free (Or.inl rfl)), I.withheld,
      fun h => (nomatch h), fun _ => rfl⟩
  · rw [ite_eq_right a]
    exact I

theorem inv_interrupt {w : W} (I : Inv w) : Inv (w.onInterrupt fixed) := by
  unfold W.onInterrupt
  by_cases a : canAppend fixed w
  · rw [ite_eq_left a]
    have sv := appends a
    exact ⟨I.replays, I.good, fun _ => sv.2, I.withheld, fun _ => rfl,
      fun h => nomatch sv.1.symm.trans (I.fenced h)⟩
  · rw [ite_eq_right a]
    exact I

theorem inv_retry {w : W} (I : Inv w) : ∀ o, Inv (w.onRetry fixed o)
  | .decided _ => by
    show Inv (if w.phase = .recovering ∧ w.armed = true then { w with phase := .serving, armed := false } else w)
    by_cases a : w.phase = .recovering ∧ w.armed = true
    · rw [ite_eq_left a]
      exact ⟨I.replays, I.good, fun _ => I.seated (Or.inr a.1), I.withheld, fun h => (nomatch h),
        fun h => nomatch a.1.symm.trans (I.fenced h)⟩
    · rw [ite_eq_right a]
      exact I
  | .pending => by
    show Inv (if w.phase = .recovering ∧ w.armed = true then { w with armed := fixed.backgroundRetry } else w)
    by_cases a : w.phase = .recovering ∧ w.armed = true
    · rw [ite_eq_left a]
      exact ⟨I.replays, I.good, I.seated, I.withheld, fun _ => rfl, I.fenced⟩
    · rw [ite_eq_right a]
      exact I
  | .revoked => by
    show Inv (if w.phase = .recovering ∧ w.armed = true then
      (if fixed.fenceWithdraws = true then { w with phase := .withdrawn, armed := false, fenced := true }
       else { w with fenced := true, armed := fixed.backgroundRetry }) else w)
    by_cases a : w.phase = .recovering ∧ w.armed = true
    · rw [ite_eq_left a]
      show Inv { w with phase := .withdrawn, armed := false, fenced := true }
      exact ⟨I.replays, I.good, fun f => absurd f (not_free (Or.inl rfl)), I.withheld,
        fun h => (nomatch h), fun _ => rfl⟩
    · rw [ite_eq_right a]
      exact I

theorem inv_withdraw {w : W} (I : Inv w) : Inv w.onWithdraw := by
  unfold W.onWithdraw
  by_cases a : w.phase = .serving ∨ w.phase = .recovering
  · rw [ite_eq_left a]
    exact ⟨I.replays, I.good, fun f => absurd f (not_free (Or.inl rfl)), I.withheld,
      fun h => (nomatch h), fun _ => rfl⟩
  · rw [ite_eq_right a]
    exact I

theorem inv_parkOn {w : W} (I : Inv w) (s : w.phase = .serving) (r : Root) (reg : Bool) :
    Inv (w.parkOn r reg) := by
  unfold W.parkOn
  cases reg with
  | true =>
    show Inv { w.promoteOn r with phase := .parked, parked := some r }
    have P := inv_promoteOn I r
    exact ⟨P.replays, P.good, fun f => absurd f (not_free (Or.inr rfl)), P.withheld,
      fun h => (nomatch h), fun h => nomatch s.symm.trans (I.fenced h)⟩
  | false =>
    show Inv { w with phase := .parked, parked := some r }
    exact ⟨I.replays, I.good, fun f => absurd f (not_free (Or.inr rfl)), I.withheld,
      fun h => (nomatch h), fun h => nomatch s.symm.trans (I.fenced h)⟩

theorem inv_beaconed {w : W} (I : Inv w) (a : canAppend fixed w) :
    Inv w.beaconed ∧ w.beaconed.phase = .serving := by
  have sv := appends a
  unfold W.beaconed
  by_cases h : w.rs.lsn = w.opening.through
  · rw [ite_eq_left h]
    have k : Entry.beacon = .sketches ∨ Entry.beacon = .beacon ∨ ∃ t, Entry.beacon = .file t := Or.inr (Or.inl rfl)
    exact ⟨inv_emit I (verify_control sv.2 k) (good_control I.good k) (fun _ => sv.2), sv.1⟩
  · rw [ite_eq_right h]
    exact ⟨I, sv.1⟩

theorem inv_park {w : W} (I : Inv w) (reg : Bool) : Inv (w.onPark fixed reg) := by
  unfold W.onPark
  by_cases a : canAppend fixed w ∧ w.rs.cut = none ∧ w.rs.dirty = false
  · rw [ite_eq_left a]
    have B := inv_beaconed I a.1
    exact inv_parkOn B.1 B.2 w.beaconed.rs.current reg
  · rw [ite_eq_right a]
    exact I

theorem inv_wake {w : W} (I : Inv w) (wall : Nat) : Inv (w.onWake fixed wall) := by
  unfold W.onWake
  cases hp : w.parked with
  | none => exact I
  | some p =>
    show Inv (if w.phase = .parked then
      ({ w with register := p :: w.register }).reopen fixed p (opened p wall false) false else w)
    by_cases k : w.phase = .parked
    · rw [ite_eq_left k]
      exact ⟨rfl, good_opened p wall false, fun _ => rfl,
        cover_claim (w := { w with register := p :: w.register }) (r := p),
        fun h => (nomatch h), fun h => nomatch h⟩
    · rw [ite_eq_right k]
      exact I

theorem inv_claim {w : W} (r : Root) (wall : Nat) : Inv (w.onClaim fixed r wall) :=
  ⟨rfl, good_opened r wall true, fun f => absurd f (rolling_not_free rfl rfl), cover_claim (w := w) (r := r),
    fun h => (nomatch h), fun h => nomatch h⟩

theorem inv_step {w : W} (I : Inv w) : ∀ e, Inv (step fixed w e)
  | .tx d => inv_tx I d
  | .flush => inv_flush I
  | .publish rp => inv_publish I rp
  | .fault => I
  | .lost rp => inv_lost I rp
  | .catalogRoot => inv_catalogRoot I
  | .promote r => inv_promote I r
  | .roll => inv_roll I
  | .boundaryCut => inv_boundaryCut I
  | .boundaryFails => inv_boundaryFails I
  | .interrupt => inv_interrupt I
  | .retry o => inv_retry I o
  | .withdraw => inv_withdraw I
  | .park reg => inv_park I reg
  | .wake wall => inv_wake I wall
  | .claim r wall => inv_claim r wall
  | .file t => inv_control I (Or.inr (Or.inr ⟨t, rfl⟩))
  | .dropSketches => inv_control I (Or.inl rfl)
  | .packet size => inv_packet I size

theorem inv_exec (w : W) (es : List Event) (I : Inv w) : Inv (exec fixed w es) := by
  induction es generalizing w with
  | nil => exact I
  | cons e es ih => exact ih (step fixed w e) (inv_step I e)

theorem inv_init : Inv init where
  replays := rfl
  good := good_opened birth 0 false
  seated := fun _ => rfl
  withheld := fun x hx => by
    have e : x = birth := List.mem_singleton.mp hx
    rw [e]
    exact Or.inl List.mem_cons_self
  armed := fun h => nomatch h
  fenced := fun h => nomatch h

/-! ## Laws -/

/-- `Inv` holds at every state any schedule reaches. -/
theorem settled {w : W} (h : Reachable fixed w) : Inv w := by
  obtain ⟨es, rfl⟩ := h
  exact inv_exec init es inv_init

/-- Replay completeness (histories 1 and 2): what the writer appended since its
    opening replays from that opening to the writer's own state. -/
theorem replay_total {w : W} (h : Reachable fixed w) : replay verify w.base.rs w.log = some w.rs :=
  (settled h).replays

/-- Both writer choices at any reachable pending cut pass replay. -/
theorem republish_accepted {w : W} (h : Reachable fixed w) {c : Cut} (hc : w.rs.cut = some c)
    (o : w.rs.owed = false) (rp : Bool) : verify w.rs (.publish (w.rs.rootFor c rp)) = true :=
  verify_named (settled h).good hc o (rootFor_named w.rs c rp)

/-- History 2: on every schedule, the first entry the writer appends on a
    continuing segment is its boundary cut, whatever runs between the segment's
    install and that cut. -/
theorem opens_with_boundary {w : W} (h : Reachable fixed w) : opens w.base.rs.owed w.log = true :=
  replay_opens w.log w.base.rs w.rs (replay_total h)

/-- History 2: a free writer owes no boundary cut. -/
theorem serving_not_owed {w : W} (h : Reachable fixed w) (f : Free w) : w.rs.owed = false :=
  (settled h).seated f

/-- History 3: a basis candidate that is not withheld is registered published. -/
theorem basis_published {w : W} (h : Reachable fixed w) {x : Root} (hx : x ∈ Candidates w)
    (free : x ∉ w.withheld) : x ∈ w.register :=
  ((settled h).withheld x hx).resolve_right free

/-- History 3: an opened root the register does not publish, still the newest
    root, makes a catalog root due. -/
theorem cold_replacement_due {w : W} (h : Reachable fixed w) (s : w.rs.stored = some w.opening)
    (unregistered : w.opening ∉ w.register) : w.catalogDue fixed = true := by
  have held : w.opening ∈ w.withheld :=
    ((settled h).withheld w.opening List.mem_cons_self).resolve_left unregistered
  unfold W.catalogDue
  rw [s]
  simp [held, fixed]

/-- History 4: a recovering writer has a retry armed that needs no client write. -/
theorem recovering_armed {w : W} (h : Reachable fixed w) (r : w.phase = .recovering) : w.armed = true :=
  (settled h).armed r

/-- History 4: from any recovering writer, a retry leaves the phase of its settlement verdict: a pending retry
    keeps recovering with its retry armed, a decided one serves and a revoked one (fence evidence) withdraws. -/
theorem retry_progress {w : W} (h : Reachable fixed w) (r : w.phase = .recovering) (o : Recovery) :
    (step fixed w (.retry o)).phase = retryPhase o := by
  have a : w.phase = .recovering ∧ w.armed = true := ⟨r, recovering_armed h r⟩
  cases o with
  | pending =>
    show (if w.phase = .recovering ∧ w.armed = true then { w with armed := fixed.backgroundRetry } else w).phase =
      .recovering
    rw [ite_eq_left a]
    exact r
  | decided _ =>
    show (if w.phase = .recovering ∧ w.armed = true then { w with phase := .serving, armed := false } else w).phase = .serving
    rw [ite_eq_left a] <;> rfl
  | revoked =>
    show (if w.phase = .recovering ∧ w.armed = true then
      (if fixed.fenceWithdraws = true then { w with phase := .withdrawn, armed := false, fenced := true }
       else { w with fenced := true, armed := fixed.backgroundRetry }) else w).phase = .withdrawn
    rw [ite_eq_left a] <;> rfl

/-- History 4: fence evidence leaves the writer withdrawn until a new claim. -/
theorem fence_withdraws {w : W} (h : Reachable fixed w) (f : w.fenced = true) : w.phase = .withdrawn :=
  (settled h).fenced f

/-- A withdrawn writer is inert: every event but a new claim leaves it unchanged (a wake needs a parked writer, a
    retry a recovering one, and every other event a seated one). -/
theorem withdrawn_stays {w : W} (p : w.phase = .withdrawn) (e : Event) (nc : ∀ r wall, e ≠ .claim r wall) :
    step fixed w e = w := by
  have ns : w.phase ≠ .serving := by rw [p]; decide
  have nr : w.phase ≠ .recovering := by rw [p]; decide
  have np : w.phase ≠ .parked := by rw [p]; decide
  cases e with
  | tx d =>
    show (if canAppend fixed w then w.emit (.tx d) else if w.phase = .recovering then { w with armed := true } else w) = w
    rw [ite_eq_right (fun h : canAppend fixed w => ns h.1), ite_eq_right nr]
  | flush =>
    show (if canAppend fixed w ∧ w.rs.cut = none ∧ w.rs.dirty = true then w.emit .cut else w) = w
    rw [ite_eq_right (fun h : canAppend fixed w ∧ w.rs.cut = none ∧ w.rs.dirty = true => ns h.1.1)]
  | publish rp =>
    show W.onPublish fixed w rp = w
    unfold W.onPublish
    split
    next => rw [ite_eq_right (fun h : canAppend fixed w => ns h.1)]
    next => rfl
  | fault => rfl
  | lost rp =>
    show W.onLost fixed w rp = w
    unfold W.onLost
    split
    next => rw [ite_eq_right (fun h : canAppend fixed w => ns h.1)]
    next => rfl
  | catalogRoot =>
    show (if canAppend fixed w ∧ w.rs.cut = none ∧ w.rs.dirty = false ∧ w.catalogDue fixed = true then
      w.lands fixed w.rs.current else w) = w
    rw [ite_eq_right (fun h : canAppend fixed w ∧ w.rs.cut = none ∧ w.rs.dirty = false ∧ w.catalogDue fixed = true =>
      ns h.1.1)]
  | promote r =>
    show (if w.phase = .serving ∧ r ∈ w.retained then w.promoteOn r else w) = w
    rw [ite_eq_right (fun h : w.phase = .serving ∧ r ∈ w.retained => ns h.1)]
  | roll =>
    show (if canAppend fixed w ∧ w.rolling = false then { w.emit .genesis with rolling := true } else w) = w
    rw [ite_eq_right (fun h : canAppend fixed w ∧ w.rolling = false => ns h.1.1)]
  | boundaryCut =>
    show (if w.phase = .serving ∧ w.rolling = true then { w.emit .boundary with rolling := false } else w) = w
    rw [ite_eq_right (fun h : w.phase = .serving ∧ w.rolling = true => ns h.1)]
  | boundaryFails =>
    show (if w.phase = .serving ∧ w.rolling = true then
      (if fixed.rollWithdraws = true ∨ w.log.isEmpty = true then
        { w with phase := .withdrawn, armed := false, rolling := false }
       else { w with rolling := false }) else w) = w
    rw [ite_eq_right (fun h : w.phase = .serving ∧ w.rolling = true => ns h.1)]
  | interrupt =>
    show (if canAppend fixed w then { w with phase := .recovering, armed := fixed.backgroundRetry } else w) = w
    rw [ite_eq_right (fun h : canAppend fixed w => ns h.1)]
  | retry o =>
    cases o with
    | pending =>
      show (if w.phase = .recovering ∧ w.armed = true then { w with armed := fixed.backgroundRetry } else w) = w
      rw [ite_eq_right (fun h : w.phase = .recovering ∧ w.armed = true => nr h.1)]
    | decided _ =>
      show (if w.phase = .recovering ∧ w.armed = true then { w with phase := .serving, armed := false } else w) = w
      rw [ite_eq_right (fun h : w.phase = .recovering ∧ w.armed = true => nr h.1)]
    | revoked =>
      show (if w.phase = .recovering ∧ w.armed = true then
        (if fixed.fenceWithdraws = true then { w with phase := .withdrawn, armed := false, fenced := true }
         else { w with fenced := true, armed := fixed.backgroundRetry }) else w) = w
      rw [ite_eq_right (fun h : w.phase = .recovering ∧ w.armed = true => nr h.1)]
  | withdraw =>
    show (if w.phase = .serving ∨ w.phase = .recovering then
      { w with phase := .withdrawn, armed := false, rolling := false } else w) = w
    rw [ite_eq_right (fun h : w.phase = .serving ∨ w.phase = .recovering => h.elim ns nr)]
  | park reg =>
    show (if canAppend fixed w ∧ w.rs.cut = none ∧ w.rs.dirty = false then
      w.beaconed.parkOn w.beaconed.rs.current reg else w) = w
    rw [ite_eq_right (fun h : canAppend fixed w ∧ w.rs.cut = none ∧ w.rs.dirty = false => ns h.1.1)]
  | wake wall =>
    show W.onWake fixed w wall = w
    unfold W.onWake
    split
    next => rw [ite_eq_right np]
    next => rfl
  | claim r wall => exact absurd rfl (nc r wall)
  | file t =>
    show (if canAppend fixed w ∧ w.rs.cut.isSome = true then w.emit (.file t) else w) = w
    rw [ite_eq_right (fun h : canAppend fixed w ∧ w.rs.cut.isSome = true => ns h.1.1)]
  | dropSketches =>
    show (if canAppend fixed w ∧ w.rs.cut.isSome = true then w.emit .sketches else w) = w
    rw [ite_eq_right (fun h : canAppend fixed w ∧ w.rs.cut.isSome = true => ns h.1.1)]
  | packet size =>
    show (if w.phase = .serving then w.emit (.packet (w.rs.lsn + size)) else w) = w
    rw [ite_eq_right ns]

/-- The Settlement law of the retry verdict, for `fixed`: once fence evidence (the `revoked` top) has been
    consumed, the writer is withdrawn and no event short of a new claim moves it, so no later `pending` or `decided`
    answer is acted on and the revocation is never retracted. A claim opens a new incarnation, a new tenure with
    its own settlement. Countermodel `Control.fence_retracts`: at `before7b1fb` a fenced writer stays recovering
    and a later decided retry serves it again. -/
theorem fence_final {w : W} (h : Reachable fixed w) (f : w.fenced = true) (es : List Event)
    (nc : ∀ e ∈ es, ∀ r wall, e ≠ .claim r wall) : exec fixed w es = w := by
  induction es with
  | nil => rfl
  | cons e es ih =>
    have s : step fixed w e = w := withdrawn_stays (fence_withdraws h f) e (nc e (List.mem_cons_self ..))
    show exec fixed (step fixed w e) es = w
    rw [s]
    exact ih (fun e' m => nc e' (List.mem_cons_of_mem _ m))

/-! ## The seat lifecycle bridge

`RTDB.Writer.SeatRoll` judges residency over the seat phase and takes `WriterSettled` as its hypothesis.
`writer_settled` derives it from `settled` at every reachable state: its `serving` field is `Inv.seated` for a free
serving writer (`serving_not_owed`), and its `recovering` field is `Inv.seated` with `Inv.armed`
(`serving_not_owed`, `recovering_armed`).
A serving writer with a roll in flight does owe its boundary cut (`Control.roll_in_flight`); `roll_resolves` shows
that from every such reachable state the cut serves with nothing owed and a failed cut withdraws. -/

theorem reachable_step {fx : Fixes} {w : W} (h : Reachable fx w) (e : Event) : Reachable fx (step fx w e) := by
  obtain ⟨es, rfl⟩ := h
  show ∃ xs, exec fx init xs = step fx (exec fx init es) e
  exact ⟨es ++ [e], _root_.Logkeeper.Fold.machine_checkpoint (step fx) init es [e]⟩

/-- The seat phase of the writer at its incarnation's epoch (`SeatPhase`): serving and recovering writers occupy
    the seat; a fence, a failed roll or recovery and a withdrawal vacate it; a park parks it. -/
def W.seatPhase (w : W) (epoch : Nat) : _root_.RTDB.Writer.SeatRoll.Phase :=
  match w.phase with
  | .serving => .serving epoch
  | .recovering => .recovering epoch
  | .withdrawn => .vacant epoch
  | .parked => .parked epoch

theorem seatPhase_serving {w : W} {epoch e : Nat} (p : w.seatPhase epoch = .serving e) : w.phase = .serving := by
  cases hw : w.phase <;> simp [W.seatPhase, hw] at p ⊢

theorem seatPhase_recovering {w : W} {epoch e : Nat} (p : w.seatPhase epoch = .recovering e) :
    w.phase = .recovering := by
  cases hw : w.phase <;> simp [W.seatPhase, hw] at p ⊢

/-- `Schedule.settled` gives `SeatRoll.WriterSettled` at every reachable state and any epoch. -/
theorem writer_settled {w : W} (h : Reachable fixed w) (epoch : Nat) :
    _root_.RTDB.Writer.SeatRoll.WriterSettled (w.seatPhase epoch) w.rolling w.rs.owed w.armed where
  serving := fun _ p r => serving_not_owed h (Or.inl ⟨seatPhase_serving p, r⟩)
  recovering := fun _ p =>
    ⟨serving_not_owed h (Or.inr (seatPhase_recovering p)), recovering_armed h (seatPhase_recovering p)⟩

/-- A roll in flight settles: from every reachable serving writer whose boundary cut is owed and in flight, the cut
    serves with no boundary owed, and a failed cut withdraws. -/
theorem roll_resolves {w : W} (h : Reachable fixed w) (s : w.phase = .serving) (r : w.rolling = true) :
    ((step fixed w .boundaryCut).phase = .serving ∧ (step fixed w .boundaryCut).rolling = false ∧
        (step fixed w .boundaryCut).rs.owed = false) ∧
      (step fixed w .boundaryFails).phase = .withdrawn := by
  have rolls : w.phase = .serving ∧ w.rolling = true := ⟨s, r⟩
  have cut : step fixed w .boundaryCut = { w.emit .boundary with rolling := false } := by
    show (if w.phase = .serving ∧ w.rolling = true then { w.emit .boundary with rolling := false } else w) = _
    rw [ite_eq_left rolls]
  have fails : (step fixed w .boundaryFails).phase = .withdrawn := by
    show (if w.phase = .serving ∧ w.rolling = true then
      (if fixed.rollWithdraws = true ∨ w.log.isEmpty = true then
        { w with phase := .withdrawn, armed := false, rolling := false }
       else { w with rolling := false }) else w).phase = .withdrawn
    have withdraws : fixed.rollWithdraws = true ∨ w.log.isEmpty = true := Or.inl rfl
    rw [ite_eq_left rolls, ite_eq_left withdraws] <;> rfl
  have phase : (step fixed w .boundaryCut).phase = .serving := by
    rw [cut]
    exact s
  have rolling : (step fixed w .boundaryCut).rolling = false := by
    rw [cut] <;> rfl
  exact ⟨⟨phase, rolling, serving_not_owed (reachable_step h .boundaryCut) (Or.inl ⟨phase, rolling⟩)⟩, fails⟩

/-- No stranded seat over every schedule: the seat a reachable writer projects to at `epoch`, held by residency at
    `held`, is released, redirects, serves with no boundary owed, recovers with its retry armed, or has a roll in
    flight whose boundary cut serves with nothing owed and whose failure withdraws. -/
theorem no_stranded_seat {w : W} (h : Reachable fixed w) (epoch held : Nat) :
    (_root_.RTDB.Writer.SeatRoll.occupancy (w.seatPhase epoch)).releases held = true ∨
      _root_.RTDB.Writer.SeatRoll.occupancy (w.seatPhase epoch) = .handedOff ∨
      (w.seatPhase epoch = .serving held ∧ w.rs.owed = false) ∨
      (w.seatPhase epoch = .recovering held ∧ w.rs.owed = false ∧ w.armed = true) ∨
      (w.seatPhase epoch = .serving held ∧ w.rolling = true ∧
        (step fixed w .boundaryCut).rs.owed = false ∧ (step fixed w .boundaryFails).phase = .withdrawn) := by
  rcases _root_.RTDB.Writer.SeatRoll.failure_settles (w.seatPhase epoch) w.rolling w.rs.owed w.armed held
      (writer_settled h epoch) with released | handed | serving | recovering | ⟨p, r⟩
  · exact Or.inl released
  · exact Or.inr (Or.inl handed)
  · exact Or.inr (Or.inr (Or.inl serving))
  · exact Or.inr (Or.inr (Or.inr (Or.inl recovering)))
  · have resolved := roll_resolves h (seatPhase_serving p) r
    exact Or.inr (Or.inr (Or.inr (Or.inr ⟨p, r, resolved.1.2.2, resolved.2⟩)))

/-! ## Replay recomputes the record; the writer refines every guarded log (history 5)

The writer's record is a Fold of its log: replaying `w.log` from the incarnation's opening `w.base` through
`Recorder.record` (`Logkeeper.Fold.machine Recorder.record`) recomputes the writer's recorder, frames, segment and
packet end included (`replayed`, `frames_fold`), on every schedule of every fix set that settles a lost reply from the
log. The packet framing is an entry (`Entry.packet`), so nothing a frame records is writer-side data the log lacks.
Countermodel `Control.blind_unrecorded`: a writer that takes a landed publication as absent logs it unrecorded.

Conversely, every log the writer's own append guard admits (`Appends`, from a reachable writer) is appended by a
`Schedule` run (`drive`, `advance`), whose record is the recorder Fold of that log (`refines`). Replay acceptance is
not enough (`Control.replay_not_writer`: replay accepts two cuts in a row, the writer never appends them). The writer
view of a Logkeeper ideal run (`Logkeeper.Ideal.WriterView`) needs that emission check.
`Chosen.ideal_restart` uses it at the committed restart cut. -/

/-- The writer's record is the recorder's fold of its log from its opening. -/
def Recorded (w : W) : Prop := w.log.foldl Recorder.record w.base = w.recorder

theorem recorded_init : Recorded init := rfl

theorem recorded_of {w v : W} (h : Recorded w) (log : v.log = w.log) (base : v.base = w.base)
    (rec : v.recorder = w.recorder) : Recorded v := by
  show v.log.foldl Recorder.record v.base = v.recorder
  rw [log, base, rec]
  exact h

/-- An append moves the record by the recorder's fold (`Logkeeper.Fold.machine_checkpoint`). -/
theorem recorded_emit {w : W} (h : Recorded w) (e : Entry) : Recorded (w.emit e) := by
  show (w.log ++ [e]).foldl Recorder.record w.base = w.recorder.record e
  exact (_root_.Logkeeper.Fold.machine_checkpoint Recorder.record w.base w.log [e]).trans
    (congrArg (fun r => [e].foldl Recorder.record r) h)

theorem recorded_lands {w : W} (h : Recorded w) (fx : Fixes) (r : Root) : Recorded (w.lands fx r) :=
  recorded_of (recorded_emit h (.publish r)) rfl rfl rfl

theorem recorded_reopen (fx : Fixes) (w : W) (r : Root) (o : RS) (rolling : Bool) :
    Recorded (w.reopen fx r o rolling) := rfl

theorem recorded_beaconed {w : W} (h : Recorded w) : Recorded w.beaconed := by
  unfold W.beaconed
  split
  · exact recorded_emit h .beacon
  · exact h

theorem recorded_parkOn {w : W} (h : Recorded w) (r : Root) (registered : Bool) :
    Recorded (w.parkOn r registered) := by
  unfold W.parkOn
  split <;> exact recorded_of h rfl rfl rfl

/-- Every event keeps the record a fold of the log, for a writer that settles a lost reply from the log. -/
theorem recorded_step {fx : Fixes} (k : fx.knowsOutcome = true) {w : W} (h : Recorded w) :
    ∀ e, Recorded (step fx w e)
  | .tx d => by
    show Recorded (w.onTx fx d)
    unfold W.onTx
    split
    · exact recorded_emit h (.tx d)
    · split <;> exact recorded_of h rfl rfl rfl
  | .flush => by
    show Recorded (w.onFlush fx)
    unfold W.onFlush
    split
    · exact recorded_emit h .cut
    · exact h
  | .publish rp => by
    show Recorded (w.onPublish fx rp)
    unfold W.onPublish
    split
    · split
      · exact recorded_lands h fx _
      · exact h
    · exact h
  | .fault => h
  | .lost rp => by
    show Recorded (w.onLost fx rp)
    simp only [W.onLost, k, ite_true]
    split
    · split
      · exact recorded_of (recorded_lands h fx _) rfl rfl rfl
      · exact h
    · exact h
  | .catalogRoot => by
    show Recorded (w.onCatalogRoot fx)
    unfold W.onCatalogRoot
    split
    · exact recorded_lands h fx _
    · exact h
  | .promote r => by
    show Recorded (w.onPromote r)
    unfold W.onPromote
    split <;> exact recorded_of h rfl rfl rfl
  | .roll => by
    show Recorded (w.onRoll fx)
    unfold W.onRoll
    split
    · exact recorded_of (recorded_emit h .genesis) rfl rfl rfl
    · exact h
  | .boundaryCut => by
    show Recorded w.onBoundaryCut
    unfold W.onBoundaryCut
    split
    · exact recorded_of (recorded_emit h .boundary) rfl rfl rfl
    · exact h
  | .boundaryFails => by
    show Recorded (w.onBoundaryFails fx)
    unfold W.onBoundaryFails
    split
    · split <;> exact recorded_of h rfl rfl rfl
    · exact h
  | .interrupt => by
    show Recorded (w.onInterrupt fx)
    unfold W.onInterrupt
    split <;> exact recorded_of h rfl rfl rfl
  | .retry (.decided _) => by
    show Recorded (if w.phase = .recovering ∧ w.armed = true then { w with phase := .serving, armed := false } else w)
    split <;> exact recorded_of h rfl rfl rfl
  | .retry .pending => by
    show Recorded (if w.phase = .recovering ∧ w.armed = true then { w with armed := fx.backgroundRetry } else w)
    split <;> exact recorded_of h rfl rfl rfl
  | .retry .revoked => by
    show Recorded (if w.phase = .recovering ∧ w.armed = true then
      (if fx.fenceWithdraws = true then { w with phase := .withdrawn, armed := false, fenced := true }
       else { w with fenced := true, armed := fx.backgroundRetry }) else w)
    split
    · split <;> exact recorded_of h rfl rfl rfl
    · exact h
  | .withdraw => by
    show Recorded w.onWithdraw
    unfold W.onWithdraw
    split <;> exact recorded_of h rfl rfl rfl
  | .park registered => by
    show Recorded (w.onPark fx registered)
    unfold W.onPark
    split
    · exact recorded_parkOn (recorded_beaconed h) _ registered
    · exact h
  | .wake wall => by
    show Recorded (w.onWake fx wall)
    unfold W.onWake
    split
    · split
      · exact recorded_reopen fx _ _ _ false
      · exact h
    · exact h
  | .claim r wall => by
    show Recorded (w.reopen fx r (opened r wall true) true)
    exact recorded_reopen fx w r _ true
  | .file t => by
    show Recorded (w.onControl fx (.file t))
    unfold W.onControl
    split
    · exact recorded_emit h (.file t)
    · exact h
  | .dropSketches => by
    show Recorded (w.onControl fx .sketches)
    unfold W.onControl
    split
    · exact recorded_emit h .sketches
    · exact h
  | .packet size => by
    show Recorded (w.onPacket size)
    unfold W.onPacket
    split
    · exact recorded_emit h (.packet (w.rs.lsn + size))
    · exact h

/-- **Replay recomputes the record** (history 5): on every schedule of a writer that settles a lost reply from the
    log, replaying its log from its opening through the recorder's fold recomputes its recorder: frames, segment and
    packet end. An instance of `Logkeeper.Fold.machine_invariant`. -/
theorem replayed {fx : Fixes} (k : fx.knowsOutcome = true) {w : W} (h : Reachable fx w) :
    w.log.foldl Recorder.record w.base = w.recorder := by
  obtain ⟨es, rfl⟩ := h
  have r : Recorded ((_root_.Logkeeper.Fold.machine (step fx)).run es init) := by
    rw [_root_.Logkeeper.Fold.machine_run]
    exact _root_.Logkeeper.Fold.machine_invariant (step fx) Recorded (fun s e hs => recorded_step k hs e) es init
      recorded_init
  exact r

/-- **Frames are a Fold of the log**: the writer's frames are the frames of the recorder machine's run
    (`Logkeeper.Fold.machine Recorder.record`) over its log from its opening. -/
theorem frames_fold {fx : Fixes} (k : fx.knowsOutcome = true) {w : W} (h : Reachable fx w) :
    w.frames = ((_root_.Logkeeper.Fold.machine Recorder.record).run w.log w.base).frames :=
  (congrArg Recorder.frames ((_root_.Logkeeper.Fold.machine_run Recorder.record w.log w.base).trans
    (replayed k h))).symm

/-- The event by which the fixed writer appends an entry: a publication names the pending cut's root (or, with no
    cut, the head's catalog root), a beacon is the idle park's, and a packet framing declares its size from the head. -/
def drive (w : W) : Entry → Event
  | .tx d => .tx d
  | .cut => .flush
  | .genesis => .roll
  | .boundary => .boundaryCut
  | .publish r =>
    match w.rs.cut with
    | some c => .publish (decide (r = w.rs.rootFor c true))
    | none => .catalogRoot
  | .file t => .file t
  | .sketches => .dropSketches
  | .beacon => .park false
  | .packet last => .packet (last - w.rs.lsn)

/-- The lower bound checked before recover_prefix calls catch_up.
Neither an acknowledged position nor a recovered installation may be lost. -/
def recoveryAdmits (acknowledged : Nat) (installed : Option Nat) (head : Nat) : Bool :=
  let protectedEnd := match installed with
    | none => acknowledged
    | some last => max last acknowledged
  decide (protectedEnd ≤ head)

theorem recovery_bounds (acknowledged : Nat) (installed : Option Nat) (head : Nat) :
    recoveryAdmits acknowledged installed head = true ↔
      acknowledged ≤ head ∧ ∀ last, installed = some last → last ≤ head := by
  cases installed <;> simp [recoveryAdmits] <;> omega

/-- The candidate is submitted to the actual event handler.
Comparing the emitted entry also detects a handler that succeeded with a different
root or packet end. A new opening cannot witness an append to this incarnation. -/
def advance (w : W) (e : Entry) : W := step fixed w (drive w e)

def Appends (w : W) (e : Entry) : Prop :=
  (advance w e).log = w.log ++ [e] ∧ (advance w e).base = w.base

instance (w : W) (e : Entry) : Decidable (Appends w e) := by
  unfold Appends
  infer_instance

/-- The window position is the next physical reservation on this Home line.
The local opening supplies its epoch only while current and clear.
The captured epoch belongs to the job or continuation, not to the retry preparing it.
The domain of pending receipts is every key of the window, independent of the job. -/
def HeldPrefix {K B : Type} (w : W) (s : RTDB.Writer.Window.State K B)
    (epoch captured appliedEpoch ack : Nat) (opening : Option Nat) : Prop :=
  w.seatPhase epoch = .serving captured ∧ opening = some epoch ∧ appliedEpoch ≤ epoch ∧
  ack = w.rs.lsn ∧ s.position = w.rs.lsn + 1 ∧ ∀ k, s.staged k = none

/-- A due, non-overlapping cut after reacquisition emits the exact next frame.
The boundary obligation follows from the reachable seat, not from the scheduler. -/
theorem held_flush_appends {K B : Type} {s : RTDB.Writer.Window.State K B}
    {w : W} {epoch captured appliedEpoch ack : Nat} {opening : Option Nat}
    (reach : Reachable fixed w) (held : HeldPrefix w s epoch captured appliedEpoch ack opening)
    (idle : w.rolling = false) (free : w.rs.cut = none) (dirty : w.rs.dirty = true) :
    Appends w .cut ∧ (advance w .cut).rs.lsn = s.position ∧
    ¬ HeldPrefix (advance w .cut) s epoch captured appliedEpoch ack opening := by
  have allowed : canAppend fixed w :=
    ⟨seatPhase_serving held.1, Or.inl ((writer_settled reach epoch).serving captured held.1 idle)⟩
  have emits : advance w .cut = w.emit .cut := by
    change W.onFlush fixed w = _
    rw [W.onFlush, ite_eq_left (show canAppend fixed w ∧ w.rs.cut = none ∧ w.rs.dirty = true from ⟨allowed, free, dirty⟩)]
  unfold Appends
  rw [emits]
  refine ⟨⟨rfl, rfl⟩, held.2.2.2.2.1.symm, ?_⟩
  intro stale
  have before := held.2.2.2.1
  have after : ack = w.rs.lsn + 1 := stale.2.2.2.1
  omega

/-- Even equal physical ends cannot license a staged decision.
After applying that transaction and acknowledging that key, every other key
must still be clear, and the previous acknowledged end no longer works. -/
theorem admission_then_apply {K B : Type} [DecidableEq K] [DecidableEq B]
    {s : RTDB.Writer.Window.State K B} {w : W} {epoch captured appliedEpoch ack : Nat}
    {opening : Option Nat} (held : HeldPrefix w s epoch captured appliedEpoch ack opening)
    (reach : Reachable fixed w) (idle : w.rolling = false)
    (request : RTDB.Writer.Window.Request K B) (sample : RTDB.Writer.Window.Witness)
    (receipt : RTDB.Writer.Window.Receipt B) (d : Decision)
    (decided : RTDB.Writer.Window.decideRequest s request sample = .decided receipt) :
    let staged := (RTDB.Writer.Window.step s request sample).2
    let applied := step fixed w (.tx d)
    let drained := RTDB.Writer.Window.acknowledge staged request.key
    ¬ HeldPrefix w staged epoch captured appliedEpoch ack opening ∧
    ¬ HeldPrefix applied drained epoch captured epoch ack opening ∧
    HeldPrefix applied drained epoch captured epoch (ack + 1) opening := by
  have allowed : canAppend fixed w :=
    ⟨seatPhase_serving held.1, Or.inl ((writer_settled reach epoch).serving captured held.1 idle)⟩
  have emits : step fixed w (.tx d) = w.emit (.tx d) := by
    change W.onTx fixed w d = _
    rw [W.onTx, ite_eq_left allowed]
  have stagedEq : (RTDB.Writer.Window.step s request sample).2 =
      RTDB.Writer.Window.stageDecided s request.key receipt := by
    simp [RTDB.Writer.Window.step, decided]
  rw [stagedEq, emits]
  intro staged applied drained
  obtain ⟨serves, live, _, endEq, pos, empty⟩ := held
  refine ⟨?_, ?_, serves, live, Nat.le_refl _, congrArg Nat.succ endEq, ?_, ?_⟩
  · intro raced
    have impossible := raced.2.2.2.2.2 request.key
    simp [staged, RTDB.Writer.Window.stageDecided, RTDB.Writer.Window.update] at impossible
  · intro stale
    have later : ack = w.rs.lsn + 1 := stale.2.2.2.1
    omega
  · simp [drained, staged, RTDB.Writer.Window.acknowledge, RTDB.Writer.Window.stageDecided,
      RTDB.Writer.Window.update, pos, applied, W.emit, W.recorder, Recorder.record, absorb]
  · intro other
    by_cases same : other = request.key <;>
      simp [drained, staged, RTDB.Writer.Window.acknowledge, RTDB.Writer.Window.stageDecided,
        RTDB.Writer.Window.update, same, empty]

/-- A retained seat cannot substitute for a serving prefix.
An unanswered attempt and a fence both block maintenance even after replay catches up. -/
theorem retry_prefix {K B : Type} {w : W} (reach : Reachable fixed w) (recovering : w.phase = .recovering)
    (s : RTDB.Writer.Window.State K B) (epoch : Nat) (outcome : Recovery) :
    let after := step fixed w (.retry outcome)
    HeldPrefix after s epoch epoch epoch after.rs.lsn (some epoch) ↔
      retryPhase outcome = .serving ∧ s.position = after.rs.lsn + 1 ∧ ∀ k, s.staged k = none := by
  intro after
  have phase : after.phase = retryPhase outcome := retry_progress reach recovering outcome
  cases outcome <;> simp [HeldPrefix, W.seatPhase, phase, retryPhase]

/-- Fail at the first missing or substituted emission, even if replay alone
would have admitted the requested entry. -/
def submitLog (w : W) (entries : List Entry) : Option W :=
  entries.foldlM (_root_.Logkeeper.Fold.guardStep Appends advance) w

theorem submitted {w : W} {entries : List Entry}
    (ok : submitLog w entries = some (entries.foldl advance w)) :
    _root_.Logkeeper.Fold.guarded Appends advance w entries :=
  (_root_.Logkeeper.Fold.guarded_iff_machineM Appends advance w entries).2 ok

/-- A guarded log is appended by the driven run, from the same opening. -/
theorem drive_run : ∀ (L : List Entry) (w : W), _root_.Logkeeper.Fold.guarded Appends advance w L →
    (L.foldl advance w).log = w.log ++ L ∧ (L.foldl advance w).base = w.base
  | [], w, _ => ⟨(List.append_nil w.log).symm, rfl⟩
  | e :: es, w, g => by
    have g' := (_root_.Logkeeper.Fold.guarded_cons Appends advance w e es).1 g
    have one : (advance w e).log = w.log ++ [e] ∧ (advance w e).base = w.base := g'.1
    have rest := drive_run es (advance w e) g'.2
    refine ⟨?_, rest.2.trans one.2⟩
    show (es.foldl advance (advance w e)).log = w.log ++ e :: es
    rw [rest.1, one.1]
    exact List.append_assoc w.log [e] es

/-- **Refinement** (history 5): every log the writer's own append guard admits from a reachable writer is the log
    of a `Schedule` run (`advance`, a run of `step fixed`) from the same opening, and that run's record is the
    recorder Fold of the log (`replayed`). -/
theorem refines {w : W} (h : Reachable fixed w) (L : List Entry)
    (g : _root_.Logkeeper.Fold.guarded Appends advance w L) :
    Reachable fixed (L.foldl advance w) ∧ (L.foldl advance w).log = w.log ++ L ∧
      (L.foldl advance w).base = w.base ∧
      (L.foldl advance w).recorder = (w.log ++ L).foldl Recorder.record w.base := by
  have reach : Reachable fixed (L.foldl advance w) :=
    _root_.Logkeeper.Fold.machine_invariant advance (Reachable fixed) (fun s e hs => reachable_step hs (drive s e))
      L w h
  have run := drive_run L w g
  refine ⟨reach, run.1, run.2, ?_⟩
  rw [← run.1, ← run.2]
  exact (replayed (fx := fixed) rfl reach).symm

/-- A successful submission determines the reached writer. The caller
does not supply the fold result or a separate proof of its guards. -/
theorem submission_result {start result : W} {entries : List Entry}
    (sent : submitLog start entries = some result) :
    entries.foldl advance start = result := by
  induction entries generalizing start with
  | nil => exact Option.some.inj sent
  | cons e es ih =>
    change (_root_.Logkeeper.Fold.guardStep Appends advance start e).bind
      (fun w => submitLog w es) = some result at sent
    by_cases ok : Appends start e
    · simp only [_root_.Logkeeper.Fold.guardStep, ite_eq_left ok, Option.bind_some] at sent
      exact ih sent
    · simp [_root_.Logkeeper.Fold.guardStep, ok] at sent

/-- Packet headers and rolls have no physical slot. Require the candidate
to finish on a physical record or be empty, so an invisible final header
cannot create a different writer at the same end. -/
def closedEntries (entries : List Entry) : Bool :=
  match entries.getLast? with
  | some .genesis | some (.packet _) => false
  | _ => true

/-- Reconstruct one incarnation from a proposed expansion of the decoded
records. The candidate supplies packet and roll annotations. Validate all
physical fields, the complete interval and packet ends before submission. -/
def reconstruct {R : Type} (start : W) (after offset : Nat) (rows : List R)
    (decode : R → Option Frame) (entries : List Entry) : Option W :=
  let frames := ((entries.foldl Recorder.record start.base).frames.drop start.base.frames.length).map
    (Frame.shift offset)
  if start.log = [] ∧ start.base.rs.lsn = after ∧ closedEntries entries = true ∧
      rows.mapM decode = some frames ∧
      frames.map Frame.lsn = (List.range rows.length).map (fun i => after + i + 1) ∧
      frames.all (fun f => decide (f.packetEnd ≤ after + rows.length)) = true then
    submitLog start entries
  else none

theorem reconstruct_submits {R : Type} {start result : W} {after offset : Nat}
    {rows : List R} {decode : R → Option Frame} {entries : List Entry}
    (ok : reconstruct start after offset rows decode entries = some result) :
    submitLog start entries = some result := by
  simp only [reconstruct] at ok
  split at ok
  · exact ok
  · contradiction

theorem reconstructed {R : Type} {start result : W} {after offset : Nat}
    {rows : List R} {decode : R → Option Frame} {entries : List Entry}
    (seated : Reachable fixed start)
    (ok : reconstruct start after offset rows decode entries = some result) :
    Reachable fixed result ∧ result.log = entries ∧ result.base = start.base ∧
    replay verify start.base.rs entries = some result.rs ∧
    start.base.rs.lsn = after ∧
    rows.mapM decode = some ((result.frames.drop start.base.frames.length).map (Frame.shift offset)) ∧
    (result.frames.drop start.base.frames.length).map Frame.lsn =
      (List.range rows.length).map (fun i => after + i + 1) := by
  simp only [reconstruct] at ok
  split at ok
  · rename_i checks
    obtain ⟨empty, origin, _, decoded, positions, _⟩ := checks
    have same := submission_result ok
    subst result
    obtain ⟨reached, log, base, recEq⟩ := refines seated entries (submitted ok)
    rw [empty, List.nil_append] at log recEq
    have replica := replay_total reached
    rw [base, log] at replica
    have emitted := congrArg Recorder.frames recEq
    change (entries.foldl advance start).frames = _ at emitted
    refine ⟨reached, log, base, replica, origin, ?_, ?_⟩
    · rw [emitted]
      exact decoded
    · rw [emitted]
      rw [List.map_map] at positions
      exact positions
  · contradiction

/-! ## Negative controls

Each schedule is run by the revision named; `decide` evaluates it. -/

namespace Control

def before9f760 : Fixes := { fixed with rollWithdraws := false }
def beforeDff60 : Fixes := { fixed with withholdAll := false, replaceCold := false }
def before7b1fb : Fixes := { fixed with backgroundRetry := false, fenceWithdraws := false }
def blind : Fixes := { fixed with knowsOutcome := false }

/-- A sibling decision at time 0: the controls below turn on positions and replay, not on decision times. -/
def tx : Event := .tx (.at .sibling 0)

/-- A root object at position 5 with stamp 7, floor 0 and no kept definition. -/
def opening : Root := ⟨5, 0, ⟨7, 0, 0⟩, 0⟩

/-- The same root keeping a definition that ended at 3. -/
def keeping : Root := ⟨5, 0, ⟨7, 0, 0⟩, 3⟩

/-- History 1a: claim at E, empty boundary cut, publication fault, a concurrent
    transaction, then the boundary root re-names the opened root. Rejected by
    `2412bb4e28`. -/
def faultThenTx : List Event := [.claim opening 0, .boundaryCut, .fault, tx, .publish true]

theorem live_head :
    replay verifyLiveHead (exec fixed init faultThenTx).base.rs (exec fixed init faultThenTx).log = none ∧
      replay verify (exec fixed init faultThenTx).base.rs (exec fixed init faultThenTx).log =
        some (exec fixed init faultThenTx).rs := by
  decide

/-- History 1b: the opening's wall clock advances the live floor past the root's.
    Rejected by `83995cab00`. -/
def wallAhead : List Event := [.claim opening 9, .boundaryCut, .publish true]

theorem live_floor :
    replay verifyLiveFloor (exec fixed init wallAhead).base.rs (exec fixed init wallAhead).log = none ∧
      replay verifyMaskFloor (exec fixed init wallAhead).base.rs (exec fixed init wallAhead).log =
        some (exec fixed init wallAhead).rs ∧
      replay verify (exec fixed init wallAhead).base.rs (exec fixed init wallAhead).log =
        some (exec fixed init wallAhead).rs := by
  decide

/-- History 1c: the raised floor also pruned a definition the root keeps.
    Rejected by `c6204b4056`. -/
def wallPrunes : List Event := [.claim keeping 9, .boundaryCut, .publish true]

theorem floor_prune :
    replay verifyMaskFloor (exec fixed init wallPrunes).base.rs (exec fixed init wallPrunes).log = none ∧
      replay verify (exec fixed init wallPrunes).base.rs (exec fixed init wallPrunes).log =
        some (exec fixed init wallPrunes).rs := by
  decide

/-- History 2: a roll's boundary cut fails, then a transaction; and a transaction
    between the install and the boundary cut. Both appended by `dff60dfc7d`. -/
def rollFails : List Event := [.roll, .boundaryFails, tx]
def rollRaced : List Event := [.roll, tx, .boundaryCut]

theorem roll_strands :
    (exec before9f760 init [.roll, .boundaryFails]).phase = .serving ∧
      (exec before9f760 init [.roll, .boundaryFails]).rolling = false ∧
      (exec before9f760 init [.roll, .boundaryFails]).rs.owed = true ∧
      replay verify (exec before9f760 init rollFails).base.rs (exec before9f760 init rollFails).log = none ∧
      opens (exec before9f760 init rollRaced).base.rs.owed (exec before9f760 init rollRaced).log = false ∧
      (exec fixed init [.roll, .boundaryFails]).phase = .withdrawn ∧
      (exec fixed init rollRaced).log = [.genesis, .boundary] := by
  decide

/-- History 3: three publications land and none is promoted. Uncovered by
    `e5513a6add`. -/
def threePending : List Event :=
  [tx, .flush, .publish false, tx, .flush, .publish false, tx, .flush, .publish false]

theorem newest_only :
    ¬ (∀ x, x ∈ Candidates (exec beforeDff60 init threePending) →
        x ∈ (exec beforeDff60 init threePending).register ∨
          x ∈ (exec beforeDff60 init threePending).withheld) ∧
      (∀ x, x ∈ Candidates (exec fixed init threePending) →
        x ∈ (exec fixed init threePending).register ∨ x ∈ (exec fixed init threePending).withheld) := by
  decide

/-- History 3: a failover claim from a root object the register does not
    publish, whose boundary root publication faulted, so no RootPublish follows
    the opening. Idle at `e5513a6add`. -/
def coldClaim : List Event := [.claim opening 0, .boundaryCut, .fault]

theorem cold_idle :
    (exec beforeDff60 init coldClaim).opening ∉ (exec beforeDff60 init coldClaim).register ∧
      (exec beforeDff60 init coldClaim).rs.stored = some (exec beforeDff60 init coldClaim).opening ∧
      (exec beforeDff60 init coldClaim).catalogDue beforeDff60 = false ∧
      (exec fixed init coldClaim).catalogDue fixed = true := by
  decide

/-- History 4: an interrupted append on an idle writer. Unarmed at `5a7d4a81c4`. -/
theorem idle_unarmed :
    (exec before7b1fb init [.interrupt]).phase = .recovering ∧
      (exec before7b1fb init [.interrupt]).armed = false ∧
      (exec before7b1fb init [.interrupt, .retry (.decided .kept)]).phase = .recovering ∧
      (exec fixed init [.interrupt, .retry (.decided .kept)]).phase = .serving := by
  decide

/-- History 4: a fenced append recovery. Stranded at `5a7d4a81c4`. -/
def fencedRecovery : List Event := [.interrupt, tx, .retry .revoked]

theorem fence_stranded :
    (exec before7b1fb init fencedRecovery).fenced = true ∧
      (exec before7b1fb init fencedRecovery).phase = .recovering ∧
      (exec fixed init fencedRecovery).phase = .withdrawn := by
  decide

/-- The settlement top is needed: read as one more decision, the fence evidence of `fencedRecovery` would serve the
    writer again; as `revoked` it withdraws it, and `revoked` is above every decision
    (`Logkeeper.Settlement.Verdict.le_revoked`), so a fence never retracts to serving. -/
theorem flat_fence :
    (exec fixed init [.interrupt, tx, .retry (.decided .kept)]).phase = .serving ∧
      (exec fixed init fencedRecovery).phase = .withdrawn ∧
      _root_.Logkeeper.Settlement.Verdict.le (.decided Kept.kept : Recovery) .revoked ∧
      ¬ _root_.Logkeeper.Settlement.Verdict.le (.revoked : Recovery) (.decided Kept.kept) := by
  decide

/-- Countermodel for `fence_final`: before `7b1fb9d5c8` a fenced recovery stays recovering, a client write re-arms
    it, and a later decided retry serves the fenced writer: the revoked verdict is retracted. -/
theorem fence_retracts :
    (exec before7b1fb init (fencedRecovery ++ [tx, .retry (.decided .kept)])).fenced = true ∧
      (exec before7b1fb init (fencedRecovery ++ [tx, .retry (.decided .kept)])).phase = .serving ∧
      (exec fixed init (fencedRecovery ++ [tx, .retry (.decided .kept)])).phase = .withdrawn := by
  decide

/-- Why `knowsOutcome` is needed, with no pre-fix revision: a writer that took a
    landed publication as absent would re-publish, and replay refuses the stale
    cutless re-publication; settling the claim by recovery does not. -/
def lostThenRetry : List Event := [.claim opening 0, .boundaryCut, .lost true, .publish true]

theorem blind_republish :
    replay verify (exec blind init lostThenRetry).base.rs (exec blind init lostThenRetry).log = none ∧
      replay verify (exec fixed init lostThenRetry).base.rs (exec fixed init lostThenRetry).log =
        some (exec fixed init lostThenRetry).rs := by
  decide

/-- The counterexample to `WriterSettled` before it took `rolling`: on the fixed writer, a roll in flight serves
    while it owes its boundary cut. -/
theorem roll_in_flight :
    (exec fixed init [.roll]).phase = .serving ∧ (exec fixed init [.roll]).rolling = true ∧
      (exec fixed init [.roll]).rs.owed = true :=
  ⟨rfl, rfl, rfl⟩

/-- `9f760b4312`'s failed roll: serving, no roll in flight, boundary still owed. -/
def strandedRoll : W := exec before9f760 init [.roll, .boundaryFails]

/-- `7b1fb9d5c8`'s idle interrupt: recovering with no retry armed. -/
def idleInterrupt : W := exec before7b1fb init [.interrupt]

/-- States only the pre-fix revisions reach do not yield `SeatRoll.WriterSettled`, so `writer_settled` reads the
    fixes `9f760b4312` and `7b1fb9d5c8`. -/
theorem unsettled :
    ¬ _root_.RTDB.Writer.SeatRoll.WriterSettled (strandedRoll.seatPhase 0) strandedRoll.rolling
        strandedRoll.rs.owed strandedRoll.armed ∧
      ¬ _root_.RTDB.Writer.SeatRoll.WriterSettled (idleInterrupt.seatPhase 0) idleInterrupt.rolling
        idleInterrupt.rs.owed idleInterrupt.armed := by
  constructor
  · intro s
    exact absurd (s.serving 0 rfl rfl) (by decide)
  · intro s
    exact absurd (s.recovering 0 rfl).2 (by decide)

/-- A writer parks a published root and wakes on it: it holds an empty segment whose head is the position it opened
    at. -/
def idleEvents : List Event := [tx, .flush, .publish false, .park true, .wake 0]

/-- `park_cold`'s beacon is needed: parking the idle writer without it would park the very root it woke from, whose
    position lies before the segment it seals (so Logkeeper does not take the fence as a parked basis). The idle
    writer orders a beacon first, and the parked root covers the beacon's position in its own segment. -/
theorem idle_park_beacons :
    (exec fixed init idleEvents).log = [] ∧
      (exec fixed init idleEvents).rs.current.through = (exec fixed init idleEvents).opening.through ∧
      ((exec fixed init idleEvents).parkOn (exec fixed init idleEvents).rs.current true).parked =
        some (exec fixed init idleEvents).opening ∧
      (exec fixed init (idleEvents ++ [.park true])).log = [.beacon] ∧
      (exec fixed init (idleEvents ++ [.park true])).parked.map Root.through = some 4 ∧
      (exec fixed init (idleEvents ++ [.park true])).frames.getLast?.map Frame.kind = some .beacon := by
  decide

/-- Countermodel for `replayed`'s hypothesis: a writer that takes a landed publication's lost reply as absence
    appends the publication to its log without recording it, so replaying its log records one frame more than the
    writer did; the writer that settles the reply from the log records exactly what replay recomputes. -/
def lostOnce : List Event := [.claim opening 0, .boundaryCut, .lost true]

theorem blind_unrecorded :
    ((exec blind init lostOnce).log.foldl Recorder.record (exec blind init lostOnce).base).frames.length =
        (exec blind init lostOnce).frames.length + 1 ∧
      ((exec fixed init lostOnce).log.foldl Recorder.record (exec fixed init lostOnce).base).frames =
        (exec fixed init lostOnce).frames := by
  decide

/-- A real decision followed by a cut. A reserved control leaves the ends equal,
and a replacement writer may serve the same fold, yet neither can reuse this admission. -/
theorem flush_after_quiescence :
    let w := step fixed init tx
    let s := { RTDB.Writer.Window.Controls.emptyState with position := 2 }
    HeldPrefix w s 1 1 1 1 (some 1) ∧ Appends w .cut ∧
    ¬ HeldPrefix w { s with position := 3 } 1 1 1 1 (some 1) ∧
    ¬ HeldPrefix w s 2 1 1 1 (some 2) ∧ ¬ HeldPrefix w s 1 1 1 1 none := by
  intro w s
  have held : HeldPrefix w s 1 1 1 1 (some 1) := ⟨rfl, rfl, Nat.le_refl _, rfl, rfl, fun _ => rfl⟩
  have reach : Reachable fixed w := reachable_step (w := init) ⟨[], rfl⟩ tx
  refine ⟨held, (held_flush_appends reach held rfl rfl rfl).1, ?_, ?_, ?_⟩
  · intro h
    exact (by decide : (3 : Nat) ≠ 2) h.2.2.2.2.1
  · intro h
    have bad : RTDB.Writer.SeatRoll.Phase.serving 2 = .serving 1 := h.1
    cases bad
  · intro h
    cases h.2.1

/-- A transaction, then two cuts with no publication between. -/
def twoCuts : List Entry := [.tx (.at .sibling 0), .cut, .cut]

/-- Countermodel for refinement through replay acceptance alone (`refines` takes the writer's guard): replay checks a
    cut against the owed boundary only, so it accepts a second cut while the first is pending; the writer cuts only
    with no cut pending, so no guarded run appends that log. -/
theorem replay_not_writer :
    (replay verify init.base.rs twoCuts).isSome = true ∧
      ¬ _root_.Logkeeper.Fold.guarded Appends advance init twoCuts := by
  decide

theorem regressed_recovery :
    recoveryAdmits 11 (some 13) 12 = false ∧ recoveryAdmits 13 (some 11) 12 = false ∧
    recoveryAdmits 13 none 12 = false ∧ recoveryAdmits 11 (some 13) 13 = true := by
  decide

/-- A boundary re-observation after an intervening decision covers 5,
is published at 8 and can be referenced by the coverage record at 9.
Substituting the cut LSN or an earlier publication fails. -/
theorem positioned_duplicate :
    let rs := (exec fixed init [.claim opening 0, .boundaryCut, tx]).rs
    let id : RootId := ⟨5, 37⟩
    rs.accepts opening = true ∧
    acceptsCoverage id (absorb rs (.publish opening)).lsn 9 id 8 = true ∧
    acceptsCoverage id 8 9 id 5 = false ∧ acceptsCoverage id 8 9 id 7 = false ∧
    acceptsCoverage id 8 9 ⟨5, 38⟩ 8 = false := by
  intro rs id
  have observed : rs.accepts opening = true := rfl
  exact ⟨observed, (coverage_after_publish observed 37 9 id 8).2 ⟨rfl, rfl, by decide⟩,
    rfl, rfl, rfl⟩

/-- Publication 8, write 9, coverage 10, write 11. Dropping the
coverage shifts the final write. Changing its reference refuses the suffix. -/
theorem interleaved_coverage :
    let rs := (exec fixed init [.claim opening 0, .boundaryCut, tx]).rs
    let d := Decision.at .sibling 0
    let id : RootId := ⟨5, 37⟩
    (coveredSuffix rs opening 37 d d id 8).map RS.lsn = some 11 ∧
    (replay verify rs [.publish opening, .tx d, .tx d]).map RS.lsn = some 10 ∧
    coveredSuffix rs opening 37 d d id 7 = none ∧
    coveredSuffix rs opening 37 d d ⟨5, 38⟩ 8 = none := by
  intro rs d id
  exact ⟨coveredSuffix_positions rs opening 37 d d rfl rfl, rfl, rfl, rfl⟩

theorem refused_emissions :
    submitLog init twoCuts = none ∧
    submitLog init [.tx (.at .sibling 0), .cut, .publish opening] = none ∧
    submitLog init [.tx (.at .sibling 0), .packet 0] = none := by
  exact ⟨rfl, rfl, rfl⟩

/-- Recovery observes one landed entry. The unknown reply changes the seat,
but neither the recorder nor the surviving suffix. A second unguarded send
would append the stale publication in the blind revision. -/
theorem recovered_once :
    let w := exec fixed init lostOnce
    let acknowledged := exec fixed init [.claim opening 0, .boundaryCut, .publish true]
    w.recorder = acknowledged.recorder ∧ w.log = acknowledged.log ∧
    replay verify w.base.rs w.log = some w.rs ∧
    submitLog (step fixed w (.retry (.decided .kept))) [.publish opening] = none :=
  by
    have same := lost_projection (exec fixed init [.claim opening 0, .boundaryCut]) true
    exact ⟨same.1, same.2, replay_total ⟨lostOnce, rfl⟩, rfl⟩

end Control

end RTDB.System.Multi.Schedule

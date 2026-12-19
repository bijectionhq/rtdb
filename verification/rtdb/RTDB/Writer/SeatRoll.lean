import Std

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

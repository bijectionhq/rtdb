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

end RTDB.Writer.SeatRoll

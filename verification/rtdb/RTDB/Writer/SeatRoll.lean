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
  cases outcome <;> cases afterRoll <;> cases recoveredUnknown <;> cases retryLanded <;> decide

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

theorem a_late_unknown_is_outside_the_admission_sample :
    unfencedSnapshot false (some false) = true ∧
      unfencedSnapshot true (some false) = false := by decide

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
#print axioms a_late_unknown_is_outside_the_admission_sample

end RTDB.Writer.SeatRoll

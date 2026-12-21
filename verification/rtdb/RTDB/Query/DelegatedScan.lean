import RTDB.Query.MemoryAdmission
import RTDB.Query.SearchVisibility
import RTDB.Query.SharedPlans

namespace RTDB.Query.DelegatedScan

/-- The coordinator fixes the database, prefix, scope, position and statement inputs.
The worker looks up the time recorded at that position, independently of its cap.
A failed lookup is an error outside this successful-read model. -/
def fragmentReply (answerAt : Nat → Answer) (requested : Nat) (cap recorded : Option Nat)
    (overlays : Bool) : Option Answer :=
  if overlays = false ∧ cap = some requested ∧ recorded = some requested then cap.map answerAt
  else none

theorem successful_fragment_agrees_with_capture (answerAt : Nat → Answer)
    (requested : Nat) (cap recorded : Option Nat) (overlays : Bool) (answer : Answer)
    (served : fragmentReply answerAt requested cap recorded overlays = some answer) :
    answer = answerAt requested := by
  unfold fragmentReply at served
  split at served
  · rename_i admitted
    simpa [admitted.2.1] using served.symm
  · contradiction

/-- A successful decode commits the whole queue. A basis miss selects the
original partition. Definite errors never enter this choice. -/
def selected (reply : Option Answer) (captured : Answer) : Answer × Bool :=
  match reply with
  | some answer => (answer, true)
  | none => (captured, false)

theorem captured_answer (answerAt : Nat → Answer) (requested : Nat)
    (cap recorded : Option Nat) (overlays : Bool) :
    (selected (fragmentReply answerAt requested cap recorded overlays) (answerAt requested)).1 =
      answerAt requested :=
  answer_after_private_miss _ _ true false
    (successful_fragment_agrees_with_capture answerAt requested cap recorded overlays)

/-- Candidate coverage precedes projection. Materializing each retained occurrence
preserves the answer even with duplicates and nulls, without identifying leases. -/
theorem projected_capture {Row Cell : Type} (rows : Nat → List Row)
    (keep nominate : Row → Bool) (borrow : Row → Cell) (own : Row → Cell)
    (requested : Nat) (cap recorded : Option Nat) (overlays : Bool)
    (covers : SearchVisibility.Covers (rows requested) keep nominate)
    (copy : ∀ row ∈ (rows requested).filter keep, borrow row = own row) :
    let read := fun t => (((rows t).filter nominate).filter keep).map borrow
    (selected (fragmentReply read requested cap recorded overlays) (read requested)).1 =
      ((rows requested).filter keep).map own := by
  intro read
  rw [captured_answer]
  unfold read
  rw [(SearchVisibility.filter_exact_iff _ _ _).mpr covers]
  exact List.map_congr_left copy

/-- A terminal result from either dispatch or reply. Only errors before
decode can be ordinary unavailability. Protected names take precedence. -/
inductive Delivery (Failure : Type) where
  | declined
  | unavailable
  | erased (cause : Failure)
  | retired (cause : Failure)
  | failed (cause : Failure)
  | decodeFailed (cause : Failure)
  | worker (cap recorded : Option Nat) (overlays : Bool)

def settle (answerAt : Nat → Except Failure Answer) (requested : Nat)
    (reply : Delivery Failure) : Except Failure Answer :=
  match reply with
  | .declined | .unavailable => answerAt requested
  | .erased cause | .retired cause | .failed cause | .decodeFailed cause => .error cause
  | .worker cap recorded overlays =>
    (selected (fragmentReply answerAt requested cap recorded overlays) (answerAt requested)).1

theorem successful_settlement (answerAt : Nat → Except Failure Answer) (requested : Nat)
    (reply : Delivery Failure) (answer : Answer)
    (success : settle answerAt requested reply = .ok answer) : answerAt requested = .ok answer := by
  cases reply with
  | declined | unavailable => exact success
  | erased | retired | failed | decodeFailed => cases success
  | worker => simpa only [settle, captured_answer] using success

open MemoryAdmission

/-- All future poll sequences in one live CPU window and all ordinary
parent reservations from a fresh child. A single held byte suffices.
Other observers (including peak counters) require their own projection. -/
theorem restart_iff {E : Type} (before attempt answer : List E)
    (limit direct spent capacity resident held : Nat)
    (live : direct + spent < limit) (room : resident + held ≤ capacity) :
    (before ++ attempt ++ answer = before ++ answer ∧
      (∀ polls, pollsFit limit direct polls = pollsFit limit (direct + spent) polls) ∧
      (∀ bytes, (reserveOrdinary capacity capacity resident 0 bytes).1 =
        (reserveOrdinary capacity capacity (resident + held) 0 bytes).1)) ↔
    (attempt = [] ∧ spent = 0 ∧ held = 0) := by
  constructor
  · rintro ⟨eq, cpu, memory⟩
    have lengths := congrArg List.length eq
    simp only [List.length_append] at lengths
    refine ⟨List.length_eq_zero_iff.mp (by omega), ?_, ?_⟩
    · apply Classical.byContradiction
      intro extra
      obtain ⟨yes, no⟩ := residual_gap limit direct (direct + spent) (by omega) live
      rw [cpu, no] at yes
      contradiction
    · apply Classical.byContradiction
      intro extra
      have fits : resident + (capacity - resident) ≤ capacity := by omega
      have full : ¬ resident + held + (capacity - resident) ≤ capacity := by omega
      have child : capacity - resident ≤ capacity := by omega
      have probe := memory (capacity - resident)
      simp [reserveOrdinary, fits, full, child] at probe
  · rintro ⟨rfl, rfl, rfl⟩
    simp

theorem admission_controls :
    openScan 4 (some 5) (some 1) = .proceed ∧
    openScan 4 (some 5) (some 0) = .saturated ∧
    openScan 5 (some 5) (some 1) = .expired ∧
    settle (fun _ => Except.ok 7) 1 (.decodeFailed 3) ≠ (Except.ok 7 : Except Nat Nat) := by
  refine ⟨rfl, rfl, rfl, ?_⟩
  intro impossible
  cases impossible

private def historicalAnswerAt (applied : Nat) : Option Nat :=
  if 2 ≤ applied then none else some 10

theorem advancing_only_worker_can_change_a_historical_answer :
    fragmentReply historicalAnswerAt 1 (some 1) (some 1) false ≠
      some (historicalAnswerAt 2) := by decide

theorem route_controls :
    fragmentReply id 1 (some 2) (some 1) false = none ∧
    fragmentReply id 1 (some 1) none false = none ∧
    fragmentReply id 1 (some 1) (some 1) true = none ∧
    selected (some []) [1] = ([], true) ∧ selected none [1] = ([1], false) ∧
    (selected (some [1]) [1]).1 = (selected none [1]).1 ∧
    (selected (some [1]) [1]).2 ≠ (selected none [1]).2 := by decide

#print axioms successful_fragment_agrees_with_capture
#print axioms captured_answer
#print axioms projected_capture
#print axioms successful_settlement
#print axioms restart_iff
#print axioms admission_controls
#print axioms advancing_only_worker_can_change_a_historical_answer
#print axioms route_controls

end RTDB.Query.DelegatedScan

import RTDB.Core.History

namespace RTDB.Core.History.Time

inductive TimeReq where
  | observed (observation : Int)
  | hint (hint observation : Int)
  | explicit (requested observation : Int)
  deriving DecidableEq, Repr

inductive TimeRefusal where
  | notAfterPredecessor (predecessor : Int)
  | leadsTooFar
  | exhausted
  deriving DecidableEq, Repr

def TimeReq.observation : TimeReq → Int
  | .observed o | .hint _ o | .explicit _ o => o

def bound (lead : Option Nat) (observation : Int) : Int :=
  lead.elim tMax (fun allowance => observation + allowance)

def stepPast (previous : Option Int) (candidate : Int) : Int :=
  previous.elim candidate (fun predecessor => max candidate (predecessor + 1))

def finish (t : Int) : Except TimeRefusal Int :=
  if tMin ≤ t ∧ t < tMax then .ok t else .error .exhausted

def assign (lead : Option Nat) (previous : Option Int) : TimeReq → Except TimeRefusal Int
  | .observed o => finish (stepPast previous o)
  | .hint h o => finish (stepPast previous (min h (bound lead o)))
  | .explicit r o =>
    if previous.all (· < r) then
      if r ≤ bound lead o then finish r else .error .leadsTooFar
    else .error (.notAfterPredecessor (previous.getD tMin))

theorem finish_ok : finish t = .ok assigned ↔ Addressable t ∧ t = assigned := by
  by_cases h : tMin ≤ t ∧ t < tMax <;> simp [finish, Addressable, h]

theorem assign_strict (h : assign lead (some previous) request = .ok t) : previous < t := by
  cases request with
  | observed observation =>
    have eq := (finish_ok.mp h).2
    exact Int.lt_of_lt_of_le (by omega : previous < previous + 1)
      (eq ▸ Int.le_max_right ..)
  | hint hint observation =>
    have eq := (finish_ok.mp h).2
    exact Int.lt_of_lt_of_le (by omega : previous < previous + 1)
      (eq ▸ Int.le_max_right ..)
  | explicit requested observation =>
    by_cases advances : previous < requested
    · by_cases within : requested ≤ bound lead observation
      · simp [assign, advances, within, finish_ok] at h
        omega
      · simp [assign, advances, within] at h
    · simp [assign, advances] at h

theorem observed_minimal :
    assign lead (some previous) (.observed observation) = finish (max observation (previous + 1)) ∧
    assign lead none (.observed observation) = finish observation :=
  ⟨rfl, rfl⟩

theorem explicit_iff :
    assign lead (some previous) (.explicit requested observation) = .ok requested ↔
      previous < requested ∧ requested ≤ bound lead observation ∧ Addressable requested := by
  by_cases advances : previous < requested <;> by_cases within : requested ≤ bound lead observation <;>
    simp [assign, advances, within, finish_ok]

theorem explicit_predecessor_refusal (notAfter : requested ≤ previous) :
    assign lead (some previous) (.explicit requested observation) =
      .error (.notAfterPredecessor previous) := by
  simp [assign, Int.not_lt.mpr notAfter]

def explicitAvailable (lead : Nat) (previous requested observed : Int) : Prop :=
  assign (some lead) (some previous) (.explicit requested observed) = .ok requested

theorem hint_stepped :
    assign lead previous (.hint hint observation) =
      finish (stepPast previous (min hint (bound lead observation))) :=
  rfl

theorem never_open (h : assign lead previous request = .ok t) : Addressable t := by
  cases request with
  | observed observation | hint observation =>
    obtain ⟨valid, rfl⟩ := finish_ok.mp h
    exact valid
  | explicit requested observation =>
    simp only [assign] at h
    split at h
    next =>
      split at h
      next =>
        obtain ⟨valid, rfl⟩ := finish_ok.mp h
        exact valid
      next => contradiction
    next => contradiction

theorem bounded_lead
    (h : assign (some allowance) (some previous) request = .ok t) :
    t ≤ max (previous + 1) (request.observation + (allowance : Int)) := by
  cases request with
  | observed observation =>
    obtain ⟨_, eq⟩ := finish_ok.mp h
    change max observation (previous + 1) = t at eq
    simp only [TimeReq.observation]
    omega
  | hint hint observation =>
    obtain ⟨_, eq⟩ := finish_ok.mp h
    change max (min hint (observation + (allowance : Int))) (previous + 1) = t at eq
    simp only [TimeReq.observation]
    omega
  | explicit requested observation =>
    simp only [assign] at h
    split at h
    next =>
      split at h
      next within =>
        obtain ⟨_, rfl⟩ := finish_ok.mp h
        exact Int.le_trans within (Int.le_max_right ..)
      next => contradiction
    next => contradiction

inductive Outcome where
  | committed
  | aborted (reason : TimeRefusal)
  deriving DecidableEq, Repr

def select (lead : Option Nat) (previous : Option Int) (request : TimeReq) :
    Except TimeRefusal (Int × Outcome) :=
  match assign lead previous request with
  | .ok t => .ok (t, .committed)
  | .error reason =>
    match request with
    | .explicit _ observation =>
      (assign lead previous (.observed observation)).map (·, .aborted reason)
    | _ => .error reason

theorem abort_fallback (h : assign lead previous (.explicit requested observation) = .error reason) :
    select lead previous (.explicit requested observation) =
      (assign lead previous (.observed observation)).map (·, .aborted reason) := by
  simp [select, h]

theorem select_strict
    (h : select lead (some previous) request = .ok (t, outcome)) : previous < t := by
  cases chosen : assign lead (some previous) request with
  | ok chosenTime =>
    simp [select, chosen] at h
    exact h.1 ▸ assign_strict chosen
  | error reason =>
    cases request with
    | observed observation => simp [select, chosen] at h
    | hint hint observation => simp [select, chosen] at h
    | explicit wanted observation =>
      cases fallback : assign lead (some previous) (.observed observation) with
      | ok fallbackTime =>
        simp [select, chosen, fallback, Except.map] at h
        exact h.1 ▸ assign_strict fallback
      | error failure => simp [select, chosen, fallback, Except.map] at h

theorem rejected_hint_is_exhausted
    (refused : assign lead previous (.hint hint observation) = .error .exhausted) :
    select lead previous (.hint hint observation) = .error .exhausted := by
  simp [select, refused]


def trace (lead : Option Nat) (previous : Option Int) : List TimeReq → List Int
  | [] => []
  | request :: remaining =>
    match select lead previous request with
    | .error _ => []
    | .ok (t, _) => t :: trace lead (some t) remaining

theorem trace_strict (lead : Option Nat) (previous : Int) (requests : List TimeReq) :
    (previous :: trace lead (some previous) requests).Pairwise (· < ·) := by
  induction requests generalizing previous with
  | nil => simp [trace]
  | cons request rest ih =>
    cases chosen : select lead (some previous) request with
    | error => simp [trace, chosen]
    | ok pair =>
      obtain ⟨t, outcome⟩ := pair
      have advances := select_strict chosen
      have ordered := ih t
      simp only [trace, chosen, List.pairwise_cons]
      refine ⟨fun later mem => ?_, List.pairwise_cons.mp ordered⟩
      rcases List.mem_cons.mp mem with rfl | mem
      · exact advances
      · exact Int.lt_trans advances ((List.pairwise_cons.mp ordered).1 later mem)

theorem fresh_trace_strict (lead : Option Nat) (requests : List TimeReq) :
    (trace lead none requests).Pairwise (· < ·) := by
  cases requests with
  | nil => simp [trace]
  | cons request rest =>
    cases selected : select lead none request with
    | error => simp [trace, selected]
    | ok pair =>
      obtain ⟨time, outcome⟩ := pair
      simpa [trace, selected] using trace_strict lead time rest

theorem unbounded_lead_preserves_the_mixed_clock_trace :
    trace none none
      [.explicit 5 10, .observed 2, .explicit 6 20, .explicit 7 20,
        .explicit 30 20, .explicit 25 30, .observed 8] = [5, 6, 20, 21, 30, 31, 32] := by
  decide

inductive Completed (lead : Option Nat) :
    Option Int → List TimeReq → List Int → Option Int → Prop where
  | none (previous : Option Int) : Completed lead previous [] [] previous
  | next {previous requests times next t outcome request}
      (selected : select lead previous request = .ok (t, outcome))
      (rest : Completed lead (some t) requests times next) :
      Completed lead previous (request :: requests) (t :: times) next

theorem completed_prefix_can_seed_replay (completed : Completed lead previous requests times last)
    (tail : List TimeReq) :
    trace lead previous (requests ++ tail) = times ++ trace lead last tail := by
  induction completed with
  | none => rfl
  | next selected _ inductionHypothesis =>
    simp [trace, selected, inductionHypothesis]

theorem resumed_stale_observation_advances
    (completed : Completed lead previous requests times (some last))
    (stale : observation ≤ last) (room : Addressable (last + 1)) :
    trace lead previous (requests ++ [.observed observation]) = times ++ [last + 1] := by
  have assigned : assign lead (some last) (.observed observation) = .ok (last + 1) := by
    change finish (max observation (last + 1)) = .ok (last + 1)
    rw [Int.max_eq_right (by omega : observation ≤ last + 1)]
    exact finish_ok.mpr ⟨room, rfl⟩
  rw [completed_prefix_can_seed_replay completed]
  simp [trace, select, assigned]

def applyRecorded (previous : Option Int) (recorded : Int) : Except TimeRefusal Int :=
  if previous.all (· < recorded) then finish recorded else .error (.notAfterPredecessor (previous.getD tMin))

theorem recorded_once (assigned : assign lead previous request = .ok recorded) :
    applyRecorded previous recorded = .ok recorded := by
  have addressable : Addressable recorded := never_open assigned
  cases previous with
  | none => simp [applyRecorded, finish_ok, addressable]
  | some predecessor =>
    have after := assign_strict assigned
    simp [applyRecorded, after, finish_ok, addressable]

theorem interactive_open_is_commit
    (sameHead : openedAt = committingAt)
    (assigned : assign lead openedAt request = .ok t) :
    assign lead committingAt request = .ok t := by
  exact sameHead ▸ assigned

structure ObservedAssignment where
  observed : Int
  time : Int
  deriving DecidableEq, Repr

def observeAndAssign (previous : Option Int) (observation : Int) :
    Except TimeRefusal ObservedAssignment :=
  (assign none previous (.observed observation)).map (⟨observation, ·⟩)

theorem ordered_projection_preserves_the_unsmoothed_observation
    (assigned : observeAndAssign (some previous) observation = .ok result) :
    result.observed = observation ∧ previous < result.time := by
  cases selected : assign none (some previous) (.observed observation) with
  | error refusal => simp [observeAndAssign, Except.map, selected] at assigned
  | ok time =>
    have advances := assign_strict selected
    simp [observeAndAssign, Except.map, selected] at assigned
    cases assigned
    exact ⟨rfl, advances⟩

theorem stale_observation_survives_assignment :
    observeAndAssign (some 30) 29 = .ok ⟨29, 31⟩ := by
  rfl

theorem cut_is_time (batchTime : Nat → Int)
    (strict : ∀ {earlier later}, earlier < later → batchTime earlier < batchTime later)
    (position cut : Nat) :
    position ≤ cut ↔ batchTime position ≤ batchTime cut := by
  constructor
  · intro order
    rcases Nat.lt_or_eq_of_le order with before | rfl
    · exact Int.le_of_lt (strict before)
    · exact Int.le_refl _
  · intro order
    by_cases included : position ≤ cut
    · exact included
    · have later : cut < position := by omega
      exact False.elim (Int.not_lt.mpr order (strict later))

theorem equal_times_same_position (batchTime : Nat → Int)
    (strict : ∀ {earlier later}, earlier < later → batchTime earlier < batchTime later)
    (first second : Nat) :
    batchTime first = batchTime second ↔ first = second := by
  constructor
  · intro equal
    have forward := (cut_is_time batchTime strict first second).mpr (Int.le_of_eq equal)
    have backward := (cut_is_time batchTime strict second first).mpr (Int.le_of_eq equal.symm)
    omega
  · rintro rfl
    rfl

def retryClock (previous observed : Int) : Int := max previous observed

theorem retry_clock_covers_predecessor : previous ≤ retryClock previous observed := Int.le_max_left ..

theorem observing_expiry_is_irreversible (expired : cutoff ≤ previous) :
    cutoff ≤ retryClock previous observed :=
  Int.le_trans expired retry_clock_covers_predecessor

end RTDB.Core.History.Time

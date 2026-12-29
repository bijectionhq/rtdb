import RTDB.Core.History
import RTDB.Core.Encoding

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

/-- The typed submit reports the refusal tag and the signed predecessor, when present. -/
def submitRefusal : TimeRefusal → Int × Int
  | .notAfterPredecessor predecessor => (1, predecessor)
  | .leadsTooFar => (2, 0)
  | .exhausted => (3, 0)

theorem submitRefusal_eq_iff (a b : TimeRefusal) :
    submitRefusal a = submitRefusal b ↔ a = b := by
  cases a <;> cases b <;> simp [submitRefusal]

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

/-- `GrantedTime::covers`: the predecessor of a grant is no earlier than the time of the head it is judged at. -/
def covers (granted prior : Option Int) : Prop :=
  match prior with
  | none => True
  | some last => match granted with
    | some above => last ≤ above
    | none => False

theorem covers_refl (t : Option Int) : covers t t := by
  cases t with
  | none => exact True.intro
  | some t => exact Int.le_refl t

theorem covers_trans {a b c : Option Int} (ab : covers a b) (bc : covers b c) : covers a c := by
  cases c with
  | none => exact True.intro
  | some c => cases b with
    | none => exact False.elim bc
    | some b => cases a with
      | none => exact False.elim ab
      | some a => exact Int.le_trans bc ab

theorem covers_antisymm {a b : Option Int} (ab : covers a b) (ba : covers b a) : a = b := by
  cases a with
  | none => cases b with
    | none => rfl
    | some b => exact False.elim ab
  | some a => cases b with
    | none => exact False.elim ba
    | some b => exact congrArg some (Int.le_antisymm ba ab)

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

/-- **A time assigned over a covering predecessor is one that `assign` gives over the covered time itself.** -/
theorem assign_covered {granted prior : Option Int} {lead : Option Nat} {request : TimeReq} {t : Int}
    (covered : covers granted prior) (assigned : assign lead granted request = .ok t) :
    assign none prior (.observed t) = .ok t := by
  have room : Addressable t := never_open assigned
  cases prior with
  | none =>
    change finish t = .ok t
    exact finish_ok.mpr ⟨room, rfl⟩
  | some last => cases granted with
    | none => exact False.elim covered
    | some above =>
      have after : above < t := assign_strict assigned
      have low : last ≤ above := covered
      change finish (max t (last + 1)) = .ok t
      rw [Int.max_eq_left (by omega : last + 1 ≤ t)]
      exact finish_ok.mpr ⟨room, rfl⟩

/-- `clock::latest`: the later of two clocks, where a missing one is below every tick. -/
def later (left right : Option Int) : Option Int :=
  match left with
  | none => right
  | some a => match right with
    | none => left
    | some b => if b ≤ a then left else right

theorem later_covers (left right : Option Int) :
    covers (later left right) left ∧ covers (later left right) right := by
  cases left with
  | none => exact ⟨True.intro, covers_refl right⟩
  | some a => cases right with
    | none => exact ⟨covers_refl (some a), True.intro⟩
    | some b =>
      by_cases low : b ≤ a
      · have same : later (some a) (some b) = some a := ite_eq_left low
        rw [same]
        exact ⟨covers_refl (some a), low⟩
      · have same : later (some a) (some b) = some b := ite_eq_right low
        have high : a ≤ b := by omega
        rw [same]
        exact ⟨high, covers_refl (some b)⟩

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

/-- Earliest available tick. The open endpoint also represents exhaustion.
    This is the observation at the lowest possible clock sample, before
    projecting a failed assignment to its refusal. -/
def earliest (previous : Option Int) : Int :=
  min tMax (stepPast previous tMin)

theorem earliest_range (previous : Option Int) :
    tMin ≤ earliest previous ∧ earliest previous ≤ tMax := by
  cases previous <;> simp [earliest, stepPast, Option.elim, Int.max_def, Int.min_def, tMin, tMax] <;> grind

theorem finish_injective {a b : Int} (ha : tMin ≤ a ∧ a ≤ tMax) (hb : tMin ≤ b ∧ b ≤ tMax) :
    finish a = finish b ↔ a = b := by
  unfold finish
  grind

/-- Observations and clamped hints use the same threshold. -/
theorem finish_step {floor : Int} (low : tMin ≤ floor) (previous : Option Int) :
    finish (stepPast previous floor) = finish (max floor (earliest previous)) := by
  cases previous <;>
    simp [stepPast, earliest, Option.elim, finish, Int.max_def, Int.min_def, tMin, tMax] at * <;> grind

theorem earliest_max (p q : Option Int) :
    earliest (max p q) = max (earliest p) (earliest q) := by
  cases p <;> cases q <;>
    simp [earliest, stepPast, Option.elim, max, Option.max, Int.min_def, tMin, tMax] <;> grind

/-- The signed observations and hints accepted by the native assignment
    interface. Explicit client timestamps belong to the general model only. -/
def TimeReq.native : TimeReq → Prop
  | .observed o => tMin ≤ o ∧ o ≤ tMax
  | .hint h o => tMin ≤ h ∧ h ≤ tMax ∧ tMin ≤ o ∧ o ≤ tMax
  | .explicit _ _ => False

theorem assign_of_earliest {a b : Option Int} (same : earliest a = earliest b)
    {r : TimeReq} (allowed : r.native) (lead : Option Nat) : assign lead a r = assign lead b r := by
  cases r with
  | explicit => exact False.elim allowed
  | observed o =>
    simp only [assign, finish_step (show tMin ≤ o from allowed.1), same]
  | hint h o =>
    have low : tMin ≤ min h (bound lead o) := by
      cases lead <;> simp [TimeReq.native, bound, Option.elim, Int.min_def, tMin, tMax] at * <;> grind
    simp only [assign, finish_step low, same]

theorem assign_iff {a b : Option Int} :
    (∀ lead r, r.native → assign lead a r = assign lead b r) ↔ earliest a = earliest b := by
  constructor
  · intro same
    have observed := same none (.observed tMin) (by simp [TimeReq.native, tMin, tMax])
    have ra := earliest_range a
    have rb := earliest_range b
    simpa only [assign, finish_step (Int.le_refl tMin), Int.max_eq_right ra.1, Int.max_eq_right rb.1,
      finish_injective ra rb] using observed
  · exact fun same lead _ req => assign_of_earliest same req lead

/-- All finite clock traces with native requests have the same quotient as
    one observation at the minimum tick. Replay and hints need no extra bit. -/
theorem native_trace_iff {a b : Option Int} :
    (∀ lead requests, (∀ r ∈ requests, r.native) → trace lead a requests = trace lead b requests) ↔
      earliest a = earliest b := by
  constructor
  · intro same
    have observed := same none [.observed tMin] (by simp [TimeReq.native, tMin, tMax])
    have ra := earliest_range a
    have rb := earliest_range b
    simp only [trace, select, assign, finish_step (Int.le_refl tMin), Int.max_eq_right ra.1,
      Int.max_eq_right rb.1] at observed
    unfold finish at observed
    grind
  · intro same lead requests legal
    cases requests with
    | nil => rfl
    | cons r rs =>
      have chosen : select lead a r = select lead b r := by
        have native := legal r (by simp)
        have eq := assign_of_earliest same native lead
        cases r with
        | explicit => exact False.elim native
        | observed | hint => simp only [select, eq]
      rw [trace, trace, chosen]

/-- Index zero is the absent predecessor. Every other code has a
    representative on the signed clock itself. -/
def representative (i : Nat) : Option Int :=
  if i = 0 then none else some (tMin + i - 1)

theorem earliest_representative {i : Nat} (room : i < 2 ^ 64) :
    earliest (representative i) = tMin + i := by
  by_cases zero : i = 0 <;>
    simp [representative, zero, earliest, stepPast, Option.elim, Int.max_def, Int.min_def,
      tMin, tMax] <;> grind

/-- A reader can choose the lead and all future native requests *after*
    the previous clock was encoded. -/
def nativeAnswers (p : Option Int) (lead : Option Nat)
    (rs : {rs : List TimeReq // ∀ r ∈ rs, r.native}) : List Int :=
  trace lead p rs.val

theorem native_answers_iff {p q : Option Int} :
    nativeAnswers p = nativeAnswers q ↔ earliest p = earliest q := by
  rw [← native_trace_iff]
  constructor
  · intro eq lead rs ok
    exact congrFun (congrFun eq lead) ⟨rs, ok⟩
  · intro same
    funext lead rs
    exact same lead rs.val rs.property

/-- There are exactly 2^64 observable states. The two exhausted signed
    predecessors have the same answers, leaving room for the absent one. -/
theorem native_capacity_iff (width : Nat) :
    Encoding.Fits (fun p => ∀ t, p = some t → tMin ≤ t ∧ t ≤ tMax) nativeAnswers width ↔
      2 ^ 64 ≤ width := by
  constructor
  · rintro ⟨write, read, correct⟩
    refine Encoding.fit_codes (fun i : Fin (2 ^ 64) => write (representative i.val)) ?_
    have legal (i : Fin (2 ^ 64)) (t : Int) (h : representative i.val = some t) :
        tMin ≤ t ∧ t ≤ tMax := by
      have := i.isLt
      simp [representative, tMin, tMax] at *
      grind
    intro i j same
    have eq := (correct _ (legal i)).symm.trans ((congrArg read same).trans (correct _ (legal j)))
    rw [native_answers_iff, earliest_representative i.isLt, earliest_representative j.isLt] at eq
    exact Fin.ext (by omega)
  · intro range
    have fits (p : Option Int) : (earliest p - tMin).toNat < 2 ^ 64 := by
      have h := earliest_range p
      simp [tMin, tMax] at *
      grind
    refine ⟨fun p => ⟨_, Nat.lt_of_lt_of_le (fits p) range⟩,
      fun i => nativeAnswers (representative i.val), ?_⟩
    intro p _
    change nativeAnswers (representative (earliest p - tMin).toNat) = nativeAnswers p
    rw [native_answers_iff, earliest_representative (fits p)]
    have := earliest_range p
    grind

/-- The extra observation in a committed adapter frame is the exact
    ordering predecessor. A successful assignment rules out the collision
    at the two exhausted predecessors, so the very same code recovers it. -/
theorem recover_assigned_predecessor {p : Option Int} {r : TimeReq} {lead : Option Nat} {t : Int}
    (signed : ∀ s, p = some s → tMin ≤ s) (assigned : assign lead p r = .ok t) :
    representative (earliest p - tMin).toNat = p := by
  have room := never_open assigned
  cases p with
  | none => simp [earliest, stepPast, Option.elim, representative, tMin, tMax, Int.min_def]
  | some s =>
    have below := assign_strict assigned
    have low := signed s rfl
    simp [Addressable, earliest, stepPast, Option.elim, representative, Int.min_def, Int.max_def,
      tMin, tMax] at *
    grind

end RTDB.Core.History.Time

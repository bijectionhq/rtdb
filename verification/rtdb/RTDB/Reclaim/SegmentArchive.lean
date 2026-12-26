import Std

set_option autoImplicit false

namespace RTDB.Reclaim.SegmentArchive

/-- A pass looks up the segment and its end before comparing the base of its remembered proof. -/
inductive Cache where
  | miss
  | hit
  | corrupt

def cacheDecision (held : Option Nat) (base : Nat) : Cache :=
  match held with
  | none => .miss
  | some start => if start = base then .hit else .corrupt

theorem hit_exactly (held : Option Nat) (base : Nat) :
    cacheDecision held base = .hit ↔ held = some base := by
  cases held with
  | none => simp [cacheDecision]
  | some start => by_cases h : start = base <;> simp [cacheDecision, h]

inductive Reading where
  | described
  | empty
  | unreachable
  | gone
  | refused

def pageAnswers (refused empty : Bool) : Prop := refused = false ∨ empty = false

def archivePage {T E : Type} (refused : Option E) (kept : List T) : Except E (List T) :=
  match kept, refused with
  | [], some error => .error error
  | _, _ => .ok kept

theorem a_page_answers_with_all_its_seals {T E : Type} (refused : Option E) (kept : List T) :
    archivePage refused kept = .ok kept ↔ pageAnswers refused.isSome kept.isEmpty := by
  cases refused <;> cases kept <;> simp [archivePage, pageAnswers]

theorem an_empty_page_preserves_the_keeper_error {T E : Type} (error : E) :
    archivePage (some error) ([] : List T) = .error error := by
  rfl

def mayConsult (reading : Reading) : Prop :=
  reading = .empty ∨ reading = .unreachable ∨ reading = .gone

def answer {T E : Type} (archived : Option T) (original : Except E (Option T)) :
    Except E (Option T) :=
  match archived with
  | some segment => .ok (some segment)
  | none => original

/-- A missing description cannot turn a failed read into a successful negative answer. -/
theorem no_evidence_preserves_refusal {T E : Type} (reason : E) :
    answer (none : Option T) (.error reason) = .error reason := rfl

theorem a_refusal_stands : ¬ mayConsult .refused ∧ ¬ mayConsult .described := by
  simp [mayConsult]

def SamePack (first last segment start stop id : Nat) : Prop :=
  first = start ∧ last = stop ∧ segment = id

def predecessor (atPos before : Nat) : Option Nat :=
  if before < atPos then some before else none

/-- A backward retry scan stays in the requested physical range or leaves via its lower endpoint. -/
theorem retry_descends {first last segment start stop id cursor before prev : Nat}
    (same : SamePack first last segment start stop id) (bounded : cursor ≤ stop)
    (step : predecessor cursor before = some prev) :
    segment = id ∧ prev = before ∧ prev < cursor ∧ (prev < start ∨ first ≤ prev ∧ prev ≤ last) := by
  obtain ⟨rfl, rfl, rfl⟩ := same
  unfold predecessor at step
  split at step
  · have eq := Option.some.inj step
    exact ⟨rfl, eq.symm, by omega, by omega⟩
  · contradiction

def NeedsPage (cursor through limit : Nat) : Prop := cursor < through ∧ limit > 0

def packBudget (first next used limit : Nat) : Option Nat :=
  if first ≤ next ∧ used < limit then some (limit - used) else none

/-- Neither a gap nor a full page permits a further read.
Even a page crossing several packs spends only its unused slots. -/
theorem page_admission {cursor through first used limit left : Nat}
    (requested : NeedsPage cursor through limit)
    (offer : packBudget first (cursor + 1) used limit = some left) :
    first ≤ cursor + 1 ∧ cursor + 1 ≤ through ∧ 0 < left ∧
      used + left = limit ∧ ∀ returned, returned ≤ left → used + returned ≤ limit := by
  unfold NeedsPage at requested
  unfold packBudget at offer
  split at offer
  · have eq := Option.some.inj offer
    refine ⟨by omega, by omega, by omega, by omega, ?_⟩
    intro returned fits
    omega
  · contradiction

end RTDB.Reclaim.SegmentArchive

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

end RTDB.Reclaim.SegmentArchive

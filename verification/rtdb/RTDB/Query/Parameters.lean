import Std

namespace RTDB.Query.Parameters

variable {V : Type}

/-- Every declared position must have a supplied argument.
Surplus arguments are legal. -/
def coversSlots (slots values : Nat) : Prop := ∀ i < slots, i < values

def sqlNumber (index : Nat) : Nat := index.succ

def lookup (values : List V) (index : Nat) : Except Nat V :=
  match values[index]? with
  | none => .error (sqlNumber index)
  | some value => .ok value

theorem covers_iff (slots values : Nat) : coversSlots slots values ↔ slots ≤ values := by
  constructor
  · intro h
    have missing := h values
    omega
  · intro h i declared
    omega

theorem lookup_covered (values : List V) (slots : Nat) :
    coversSlots slots values.length ↔
      ∀ i < slots, ∃ v, lookup values i = .ok v := by
  constructor
  · intro covers i declared
    exact ⟨values[i]'(covers i declared), by
      simp [lookup, List.getElem?_eq_getElem (covers i declared)]⟩
  · intro bound i declared
    obtain ⟨v, found⟩ := bound i declared
    by_cases inside : i < values.length
    · exact inside
    · simp [lookup, List.getElem?_eq_none (Nat.le_of_not_gt inside)] at found

theorem first_missing (values : List V) (slots : Nat) (short : ¬ coversSlots slots values.length) :
    values.length < slots ∧ lookup values values.length = .error (values.length + 1) := by
  rw [covers_iff] at short
  exact ⟨by omega, by simp [lookup, sqlNumber]⟩

inductive Slot where
  | ordinary
  | endpoint

inductive Argument (V : Type) where
  | nullish (value : V)
  | temporal (value : V)
  | other (value : V)

def Argument.value : Argument V → V
  | .nullish v | .temporal v | .other v => v

def bindValue (slot : Option Slot) (arg : Argument V) (null : V) : Option V :=
  match slot, arg with
  | some .ordinary, .nullish _ => some null
  | some .endpoint, .other _ => none
  | _, _ => some arg.value

theorem untyped_surplus (slots : List Slot) (index : Nat) (extra : slots.length ≤ index)
    (arg : Argument V) (null : V) :
    bindValue slots[index]? arg null = some arg.value := by
  rw [List.getElem?_eq_none extra]
  cases arg <;> rfl

theorem refuses_only_non_temporal_endpoints (slot : Option Slot) (arg : Argument V) (null : V) :
    bindValue slot arg null = none ↔ slot = some .endpoint ∧ ∃ v, arg = .other v := by
  cases slot with
  | none => cases arg <;> simp [bindValue]
  | some s => cases s <;> cases arg <;> simp [bindValue]

theorem nullish_keeps_endpoint (v null : V) :
    bindValue (some .ordinary) (.nullish v) null = some null ∧
    bindValue (some .endpoint) (.nullish v) null = some v := by
  exact ⟨rfl, rfl⟩

#print axioms lookup_covered
#print axioms first_missing
#print axioms untyped_surplus
#print axioms refuses_only_non_temporal_endpoints
#print axioms nullish_keeps_endpoint

end RTDB.Query.Parameters

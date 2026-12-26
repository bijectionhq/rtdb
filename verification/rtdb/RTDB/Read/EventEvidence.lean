import Std

/-! Evidence permitted on the four operations of a stored event page. -/

set_option autoImplicit false

namespace RTDB.Read.EventEvidence

inductive Operation where
  | delete
  | erase
  | put
  | redacted

def admission (op : Operation) (bytes : Nat) : Prop :=
  op ≠ .redacted ∧ 0 < bytes

def namesUnits (op : Operation) : Prop := op = .delete

def identified (positioned originated : Bool) : Prop :=
  positioned = true ∨ originated = true

def stands (op : Operation) (positioned originated empty : Bool) : Prop :=
  op = .redacted → identified positioned originated ∧ empty = false

/-- Absence of the admission column value differs from a present zero-length admission. -/
def accepted (op : Operation) (positioned originated empty : Bool) (bytes : Option Nat) (units : Bool) : Prop :=
  stands op positioned originated empty ∧
  (∀ n, bytes = some n → admission op n) ∧
  (units = true → namesUnits op)

/-- A redacted row retains identity and time alone among these fields. -/
theorem redaction_iff (positioned originated empty : Bool) (bytes : Option Nat) (units : Bool) :
    accepted .redacted positioned originated empty bytes units ↔
      identified positioned originated ∧ empty = false ∧ bytes = none ∧ units = false := by
  constructor
  · rintro ⟨time, payload, deletion⟩
    obtain ⟨identity, nonempty⟩ := time rfl
    refine ⟨identity, nonempty, ?_, ?_⟩
    · cases bytes with
      | none => rfl
      | some n => exact ((payload n rfl).1 rfl).elim
    · cases units with
      | false => rfl
      | true => cases (show Operation.redacted = Operation.delete from deletion rfl)
  · rintro ⟨identity, nonempty, rfl, rfl⟩
    exact ⟨fun _ => ⟨identity, nonempty⟩, fun _ h => by cases h, fun h => by cases h⟩

/-- Carrying units together with an admission pins the operation and requires actual bytes. -/
theorem with_units (op : Operation) (positioned originated empty : Bool) (bytes : Nat) :
    accepted op positioned originated empty (some bytes) true ↔ op = .delete ∧ 0 < bytes := by
  cases op <;> simp [accepted, stands, admission, namesUnits]

theorem origin_substitutes_for_position (op : Operation) (empty : Bool) (bytes : Option Nat) (units : Bool) :
    accepted op false true empty bytes units ↔ accepted op true false empty bytes units := by
  simp [accepted, stands, identified]

end RTDB.Read.EventEvidence

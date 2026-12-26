import Std

/-! Evidence permitted on the four operations of a stored event page. -/

set_option autoImplicit false

namespace RTDB.Read.EventEvidence

inductive Operation where
  | delete
  | erase
  | put
  | redacted

/-- A page has two validity endpoints, one system time and an optional recency. -/
inductive SummaryField where
  | validity
  | systemTime
  | recency
  | other

def checkedTime (field : SummaryField) : Prop :=
  field = .validity ∨ field = .systemTime

def optionalSummary (field : SummaryField) : Prop := field = .recency

def redactionMarker (field : SummaryField) (observed : Bool) : Prop :=
  field = .systemTime ∧ observed = true

/-- Every redaction marker belongs to a clock whose summary the writer had to record and check. -/
theorem marked_clock_is_required {field : SummaryField} {observed : Bool}
    (marked : redactionMarker field observed) :
    checkedTime field ∧ ¬ optionalSummary field ∧ observed = true := by
  obtain ⟨rfl, present⟩ := marked
  exact ⟨Or.inr rfl, by simp [optionalSummary], present⟩

def redactedTag : Operation → Bool
  | .redacted => true
  | _ => false

/-- The writer scans the operation tags that actually occur, regardless of which legs the schema declares. -/
theorem system_time_reports_redactions (rows : List Operation) :
    redactionMarker .systemTime (rows.any redactedTag) ↔ .redacted ∈ rows := by
  unfold redactionMarker
  induction rows with
  | nil => simp
  | cons op rows ih =>
    rw [List.any_cons, List.mem_cons]
    cases op <;> simp_all [redactedTag]

#print axioms marked_clock_is_required
#print axioms system_time_reports_redactions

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
    refine ⟨fun _ => ⟨identity, nonempty⟩, ?_, ?_⟩
    · intro _ h; cases h
    · intro h; cases h

/-- Carrying units together with an admission pins the operation and requires actual bytes. -/
theorem with_units (op : Operation) (positioned originated empty : Bool) (bytes : Nat) :
    accepted op positioned originated empty (some bytes) true ↔ op = .delete ∧ 0 < bytes := by
  cases op <;> simp [accepted, stands, admission, namesUnits]

theorem origin_substitutes_for_position (op : Operation) (empty : Bool) (bytes : Option Nat) (units : Bool) :
    accepted op false true empty bytes units ↔ accepted op true false empty bytes units := by
  simp [accepted, stands, identified]

end RTDB.Read.EventEvidence

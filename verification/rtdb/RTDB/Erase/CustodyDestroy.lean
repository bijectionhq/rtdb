import Std

namespace RTDB.Erase.CustodyDestroy

structure Due where
  origin : Nat
  revocation : Nat
  deadline : Int

def relevant (origin : Nat) (endsFamily : Bool) (due : Due) : Bool :=
  endsFamily || decide (due.origin = origin)

def waitsOn (origin : Nat) (endsFamily : Bool) (owed : List Due) : List Due :=
  owed.filter (relevant origin endsFamily)

def disposalMayDelete (origin : Nat) (endsFamily : Bool) (owed : List Due) : Bool :=
  (waitsOn origin endsFamily owed).isEmpty

theorem a_nonfinal_disposal_waits_exactly_on_its_origin (origin : Nat) (owed : List Due) :
    disposalMayDelete origin false owed = true ↔ ∀ due ∈ owed, due.origin ≠ origin := by
  simp [disposalMayDelete, waitsOn, relevant, List.filter_eq_nil_iff]

theorem a_final_disposal_waits_on_the_whole_family (origin : Nat) (owed : List Due) :
    disposalMayDelete origin true owed = true ↔ owed = [] := by
  cases owed <;> simp [disposalMayDelete, waitsOn, relevant]

/-- Erase and ErasePlaced project to true in native rows.
Only Mutation::Erase projects to true in the typed arms. -/
structure Request where
  main : List Bool
  otherwise : List Bool
  ops : List Bool
  onFalse : List Bool
  generationLease : Bool
  validatesOnly : Bool
  ticket : Bool
  reactionEdits : Bool
  issuedFenceWrites : Bool

def Request.usesErasure (r : Request) : Bool :=
  r.main.any id || r.otherwise.any id || (r.ops ++ r.onFalse).any id

def Request.batchable (r : Request) : Bool :=
  !r.generationLease && !r.usesErasure && !r.validatesOnly && !r.ticket &&
    !(r.reactionEdits || r.issuedFenceWrites)

theorem erase_excludes_burst (r : Request)
    (effect : true ∈ r.main ∨ true ∈ r.otherwise ∨ true ∈ r.ops ∨ true ∈ r.onFalse) :
    r.batchable = false := by
  have erased : r.usesErasure = true := by
    simpa [Request.usesErasure, List.any_eq_true, or_assoc] using effect
  simp [Request.batchable, erased]

theorem primary_only_misses_an_alternative :
    let r : Request := ⟨[], [], [false], [true], false, false, false, false, false⟩
    r.ops.any id = false ∧ r.batchable = false := by decide

inductive MissingKey where
  | erased | fault
  deriving DecidableEq

def explain (erased : Bool) : MissingKey :=
  if erased then .erased else .fault

theorem an_unexplained_missing_key_faults (erased : Bool) :
    explain erased = .fault ↔ erased = false := by
  cases erased <;> decide

#print axioms a_nonfinal_disposal_waits_exactly_on_its_origin
#print axioms a_final_disposal_waits_on_the_whole_family
#print axioms erase_excludes_burst
#print axioms primary_only_misses_an_alternative
#print axioms an_unexplained_missing_key_faults

end RTDB.Erase.CustodyDestroy

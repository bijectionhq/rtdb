/-!
# The rights that a write needs

These are the decisions of `rust/crates/trust/src/rights/write_step.rs`.
The link area `write_rights` compares them with the contracts of that file.
-/

namespace RTDB.Transaction.WriteRights

/-- `WritePath` of `trust/src/rights/write_step.rs`. -/
inductive WritePath where
  | native
  | session
  | typed
  deriving DecidableEq, Repr

/-- `WriteUse` of `trust/src/rights/write_step.rs`. -/
structure WriteUse where
  erases : Bool
  writes : Bool
  reads : Bool
  deriving DecidableEq, Repr

/-- `WriteNeeds` of `trust/src/rights/write_step.rs`. -/
structure WriteNeeds where
  erase : Bool
  write : Bool
  read : Bool
  deriving DecidableEq, Repr

/-- `needs` of `trust/src/rights/write_step.rs`. -/
def needs (path : WritePath) (used : WriteUse) : WriteNeeds where
  erase := used.erases
  write := used.writes || path == .session
  read := used.reads || (path == .native && !used.erases && !used.writes)

/-- No path asks less than what the write does. -/
theorem every_effect_is_asked (path : WritePath) (used : WriteUse) :
    (used.erases = true → (needs path used).erase = true) ∧
    (used.writes = true → (needs path used).write = true) ∧
    (used.reads = true → (needs path used).read = true) := by
  obtain ⟨erases, writes, reads⟩ := used
  cases path <;> cases erases <;> cases writes <;> cases reads <;> simp [needs]

/-- Erase is asked of an erase alone. -/
theorem erase_is_asked_of_an_erase_alone (path : WritePath) (used : WriteUse) :
    (needs path used).erase = used.erases := rfl

#print axioms every_effect_is_asked
#print axioms erase_is_asked_of_an_erase_alone

end RTDB.Transaction.WriteRights

/-! The last write of two control records (`rust/crates/cell-records/src/settlement.rs`).

A fence identity is installed by an installation record and a lineage register. A founder entry is signed under the trust
history, which is another register. A process can stop between two writes, and the next one that asks goes on.
`FenceLineages::install` and `ControlRecords::settle_founder` judge every write again at the next read. -/

set_option autoImplicit false

namespace RTDB.Cell.Settlement

inductive Installation where
  | unrecorded | pending (own : Bool) | installed
  deriving DecidableEq

inductive InstallStep where
  | answer | settle | propose | create
  deriving DecidableEq

/-- The next step of an installation. `registered` says that a lineage stands. -/
def installStep (held : Installation) (registered : Bool) : InstallStep :=
  match held with
  | .installed => .answer
  | .unrecorded => if registered then .settle else .propose
  | .pending own => if registered then .settle else if own then .create else .propose

def entrySettles (signed current : Nat) : Bool := decide (signed = current)

/-- A lineage that stands is never proposed over or created again. -/
theorem registered_lineage_is_kept (held : Installation) :
    installStep held true = .answer \/ installStep held true = .settle := by
  cases held <;> simp [installStep]

/-- An installed identity whose lineage object is lost gets no fresh lineage. -/
theorem lost_lineage_is_not_installed_again (registered : Bool) : installStep .installed registered = .answer := rfl

/-- A pending installation blocks no ledger: without a lineage each one proposes its own and then creates it. -/
theorem pending_installation_blocks_nobody {held : Installation} (open_ : held ≠ .installed) :
    (installStep held false = .propose \/ installStep held false = .create) /\ installStep (.pending true) false = .create := by
  refine And.intro ?_ rfl
  cases held with
  | installed => exact absurd rfl open_
  | unrecorded => exact Or.inl rfl
  | pending own => cases own <;> simp [installStep]

/-- Revisions only grow, so an entry settles only if the revision that signed it was current when the entry landed. -/
theorem settled_entry_was_current {signed landed current : Nat} (signs : signed ≤ landed) (grows : landed ≤ current)
    (settles : entrySettles signed current = true) : landed = signed := by
  have same : signed = current := of_decide_eq_true settles
  omega

/-- An entry that a rotation overtook does not settle, so it is signed anew before anyone gets an answer. -/
theorem overtaken_entry_does_not_settle {signed current : Nat} (overtaken : signed < current) :
    entrySettles signed current = false :=
  decide_eq_false (Nat.ne_of_lt overtaken)

#print axioms registered_lineage_is_kept
#print axioms pending_installation_blocks_nobody
#print axioms settled_entry_was_current

end RTDB.Cell.Settlement

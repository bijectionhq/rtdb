import RTDB.Link.Generated
import RTDB.Transaction.WriteRights

/-! The specifications of `rust/crates/trust/src/rights/write_step.rs` are the definitions of `RTDB.Transaction.WriteRights`. -/

namespace RTDB.Link.write_rights

/-- The mirror of a generated `WritePath`. -/
def writePathOf : WritePath → RTDB.Transaction.WriteRights.WritePath
  | .Native => .native
  | .Session => .session
  | .Typed => .typed

/-- The mirror of a generated `WriteUse`. -/
def writeUseOf : WriteUse → RTDB.Transaction.WriteRights.WriteUse
  | ⟨erases, writes, reads⟩ => ⟨erases, writes, reads⟩

/-- The mirror of a generated `WriteNeeds`. -/
def writeNeedsOf : WriteNeeds → RTDB.Transaction.WriteRights.WriteNeeds
  | ⟨erase, write, read⟩ => ⟨erase, write, read⟩

theorem link_needs (path : WritePath) (used : WriteUse) :
    writeNeedsOf (needs path used) = RTDB.Transaction.WriteRights.needs (writePathOf path) (writeUseOf used) := by
  obtain ⟨erases, writes, reads⟩ := used
  cases path <;> cases erases <;> cases writes <;> cases reads <;>
    (dsimp only [needs, RTDB.Transaction.WriteRights.needs, writeNeedsOf, writeUseOf, writePathOf];
     simp [BEq.beq])

#print axioms link_needs

end RTDB.Link.write_rights

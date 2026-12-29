import RTDB.Link.Generated
import RTDB.Transaction.WriteRights

/-! The projection in `verification/verus/write_rights/laws.rs` characterizes coverage of `RightSet::of_write`.
The effect counts come from `rust/crates/tx-derive/src/model/effect_use.rs`. -/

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

theorem empty_demand_iff (path : WritePath) (used : WriteUse) :
    writeNeedsOf (needs path used) = ⟨false, false, false⟩ ↔
      writePathOf path = .typed ∧ writeUseOf used = ⟨false, false, false⟩ := by
  rw [link_needs]
  exact RTDB.Transaction.WriteRights.empty_demand_iff _ _

theorem link_typed_use_spec (erases onlyErases guarded readsRows : Bool) :
    writeUseOf (typed_use_spec erases onlyErases guarded readsRows) =
      RTDB.Transaction.WriteRights.typedUse erases onlyErases guarded readsRows := by
  cases erases <;> cases onlyErases <;> cases guarded <;> cases readsRows <;> rfl

theorem typed_plan_rights (erases onlyErases guarded readsRows : Bool) :
    writeNeedsOf (needs .Typed (typed_use_spec erases onlyErases guarded readsRows)) =
      ⟨erases, !onlyErases, guarded || readsRows⟩ := by
  rw [link_needs, link_typed_use_spec]
  exact RTDB.Transaction.WriteRights.typed_rights erases onlyErases guarded readsRows

/-- The mirror of a generated `Does`. -/
def doesOf : Does → RTDB.Transaction.WriteRights.Does
  | .Erases => .erases
  | .Writes => .writes

/-- The mirror of a generated `EffectUse`. -/
def effectUseOf : EffectUse → RTDB.Transaction.WriteRights.EffectUse
  | ⟨erases, writes⟩ => ⟨erases, writes⟩

theorem link_grown (used : EffectUse) (does : Does) :
    effectUseOf (grown used does) = RTDB.Transaction.WriteRights.grown (effectUseOf used) (doesOf does) := by
  obtain ⟨erases, writes⟩ := used
  cases does <;> cases erases <;> cases writes <;>
    first
    | rfl
    | (dsimp only [grown, RTDB.Transaction.WriteRights.grown, effectUseOf, doesOf]; simp [BEq.beq])

theorem link_joined (first second : EffectUse) :
    effectUseOf (joined first second) = RTDB.Transaction.WriteRights.joined (effectUseOf first) (effectUseOf second) := by
  obtain ⟨erases, writes⟩ := first
  obtain ⟨others, more⟩ := second
  cases erases <;> cases writes <;> cases others <;> cases more <;> rfl

#print axioms link_needs
#print axioms empty_demand_iff
#print axioms link_typed_use_spec
#print axioms typed_plan_rights
#print axioms link_grown
#print axioms link_joined

end RTDB.Link.write_rights

/-!
# The rights that a write needs

These are the decisions of `rust/crates/trust/src/rights/set.rs`, and of `rust/crates/tx-derive/src/model/effect_use.rs`,
which counts what the effects of a write do.
The link area `write_rights` compares them with the contracts of those files.
-/

namespace RTDB.Transaction.WriteRights

/-- `WritePath` of `trust/src/rights/set.rs`. -/
inductive WritePath where
  | native
  | session
  | typed
  deriving DecidableEq, Repr

/-- `WriteUse` of `trust/src/rights/set.rs`. -/
structure WriteUse where
  erases : Bool
  writes : Bool
  reads : Bool
  deriving DecidableEq, Repr

/-- `WriteNeeds` of `verification/verus/write_rights/laws.rs`. -/
structure WriteNeeds where
  erase : Bool
  write : Bool
  read : Bool
  deriving DecidableEq, Repr

/-- `needs` of `verification/verus/write_rights/laws.rs`. -/
def needs (path : WritePath) (used : WriteUse) : WriteNeeds where
  erase := used.erases
  write := used.writes || path == .session
  read := used.reads || (path == .native && !used.erases && !used.writes)

/-- The adapter classifies the operations with the writer's erasure rule.
A guard alone requires Read, independent of any dependency of the operations. -/
def typedUse (erases onlyErases guarded readsRows : Bool) : WriteUse where
  erases := erases
  writes := !onlyErases
  reads := guarded || readsRows

theorem typed_rights (erases onlyErases guarded readsRows : Bool) :
    needs .typed (typedUse erases onlyErases guarded readsRows) =
      ⟨erases, !onlyErases, guarded || readsRows⟩ := by
  cases onlyErases <;> cases guarded <;> cases readsRows <;> rfl

/-- No path asks less than what the write does. -/
theorem every_effect_is_asked (path : WritePath) (used : WriteUse) :
    (used.erases = true → (needs path used).erase = true) ∧
    (used.writes = true → (needs path used).write = true) ∧
    (used.reads = true → (needs path used).read = true) := by
  obtain ⟨erases, writes, reads⟩ := used
  cases path <;> cases erases <;> cases writes <;> cases reads <;> simp [needs]

/-- Only a typed request without effects or reads has no demand.
A native validation still reads and a session still writes. -/
theorem empty_demand_iff (path : WritePath) (used : WriteUse) :
    needs path used = ⟨false, false, false⟩ ↔
      path = .typed ∧ used = ⟨false, false, false⟩ := by
  obtain ⟨erases, writes, reads⟩ := used
  cases path <;> cases erases <;> cases writes <;> cases reads <;> decide

/-- Erase is asked of an erase alone. -/
theorem erase_is_asked_of_an_erase_alone (path : WritePath) (used : WriteUse) :
    (needs path used).erase = used.erases := rfl

/-- `Does` of `tx-derive/src/model/effect_use.rs`. -/
inductive Does where
  | erases
  | writes
  deriving DecidableEq, Repr

/-- `EffectUse` of `tx-derive/src/model/effect_use.rs`. -/
structure EffectUse where
  erases : Bool
  writes : Bool
  deriving DecidableEq, Repr

/-- `grown` of `tx-derive/src/model/effect_use.rs`: what the effects do with one more. -/
def grown (used : EffectUse) (does : Does) : EffectUse where
  erases := used.erases || does == .erases
  writes := used.writes || does == .writes

/-- `joined` of `tx-derive/src/model/effect_use.rs`: what two branches do together. -/
def joined (first second : EffectUse) : EffectUse where
  erases := first.erases || second.erases
  writes := first.writes || second.writes

/-- `Effects::used`: the row effects of a branch, counted one after the other from what its catalog effects do. -/
def branch (catalog : EffectUse) (effects : List Does) : EffectUse := effects.foldl grown catalog

theorem branch_erases (effects : List Does) (catalog : EffectUse) :
    (branch catalog effects).erases = (catalog.erases || effects.any (· == .erases)) := by
  induction effects generalizing catalog with
  | nil => simp [branch]
  | cons first rest ih =>
    have step := ih (grown catalog first)
    simp only [branch, List.foldl_cons] at step ⊢
    rw [step]
    simp only [grown, List.any_cons, Bool.or_assoc]

theorem branch_writes (effects : List Does) (catalog : EffectUse) :
    (branch catalog effects).writes = (catalog.writes || effects.any (· == .writes)) := by
  induction effects generalizing catalog with
  | nil => simp [branch]
  | cons first rest ih =>
    have step := ih (grown catalog first)
    simp only [branch, List.foldl_cons] at step ⊢
    rw [step]
    simp only [grown, List.any_cons, Bool.or_assoc]

/-- A branch that has an erase counts as one that erases. -/
theorem an_erase_is_counted {effects : List Does} (catalog : EffectUse) (named : Does.erases ∈ effects) :
    (branch catalog effects).erases = true := by
  have some : effects.any (· == .erases) = true := List.any_eq_true.mpr ⟨.erases, named, by decide⟩
  rw [branch_erases, some, Bool.or_true]

/-- A branch that has another effect counts as one that writes. -/
theorem a_write_is_counted {effects : List Does} (catalog : EffectUse) (named : Does.writes ∈ effects) :
    (branch catalog effects).writes = true := by
  have some : effects.any (· == .writes) = true := List.any_eq_true.mpr ⟨.writes, named, by decide⟩
  rw [branch_writes, some, Bool.or_true]

/-- **Each effect of either branch asks for its right**, on every path, although only one branch will apply. -/
theorem each_effect_of_either_branch_is_asked (path : WritePath) (reads : Bool) (one other : EffectUse)
    (first second : List Does) :
    let used := joined (branch one first) (branch other second)
    let asked := needs path ⟨used.erases, used.writes, reads⟩
    (Does.erases ∈ first ∨ Does.erases ∈ second → asked.erase = true) ∧
    (Does.writes ∈ first ∨ Does.writes ∈ second → asked.write = true) := by
  intro used asked
  constructor
  · intro named
    refine (every_effect_is_asked path ⟨used.erases, used.writes, reads⟩).1 ?_
    show ((branch one first).erases || (branch other second).erases) = true
    rcases named with here | there
    · rw [an_erase_is_counted one here, Bool.true_or]
    · rw [an_erase_is_counted other there, Bool.or_true]
  · intro named
    refine (every_effect_is_asked path ⟨used.erases, used.writes, reads⟩).2.1 ?_
    show ((branch one first).writes || (branch other second).writes) = true
    rcases named with here | there
    · rw [a_write_is_counted one here, Bool.true_or]
    · rw [a_write_is_counted other there, Bool.or_true]

/-- A branch without an erase asks for no right to erase, and a branch of erases alone for no right to write. -/
theorem a_branch_counts_no_more_than_it_has (writes : Bool) (effects : List Does) :
    ((branch ⟨false, writes⟩ effects).erases = true → Does.erases ∈ effects) ∧
    ((branch ⟨false, false⟩ effects).writes = true → Does.writes ∈ effects) := by
  constructor
  · intro counted
    rw [branch_erases, Bool.false_or] at counted
    obtain ⟨does, named, same⟩ := List.any_eq_true.mp counted
    exact eq_of_beq same ▸ named
  · intro counted
    rw [branch_writes, Bool.false_or] at counted
    obtain ⟨does, named, same⟩ := List.any_eq_true.mp counted
    exact eq_of_beq same ▸ named

#print axioms typed_rights
#print axioms empty_demand_iff
#print axioms every_effect_is_asked
#print axioms each_effect_of_either_branch_is_asked
#print axioms a_branch_counts_no_more_than_it_has
#print axioms erase_is_asked_of_an_erase_alone

end RTDB.Transaction.WriteRights

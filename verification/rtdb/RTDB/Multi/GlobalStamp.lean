import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 V6, §13 A4: global records stamped at home's version on every shard (claim-basis v2 review
counterexample 1).

On a shard other than home, every effect of home's global record at `vg` (a definition, a catalog change, a custody
group's creation or revocation) is stamped `(vg, home's time)`, never at the shard's own head, and the shard's cut is
unchanged by the fold. A positional metadata lookup at the head reads every folded global record
(`lookup_basis(head) = ⊤`); one at any other basis `b` reads exactly the effects stamped at or below `b`. At N = 1,
`apply_global(e, head.position, head.time) = apply(e)` and `lookup_basis` is the identity on every stamp home holds.

Production correspondence (`shells/global-stamp.json`):
- `rust/crates/fold-persisted/src/meta/fold_meta.rs`: `FoldMeta::{apply, apply_global, lookup_basis, table}`
  (`apply`, `applyGlobal`, `lookupBasis`, `visible`).
- `rust/crates/fold-persisted/src/meta/fold_meta/view.rs` (`definition`, `tables`, `custody_placements`),
  `custody.rs` (`custody_inventory`) and `fold-persisted/src/read.rs`: every positional lookup goes through
  `lookup_basis`.
- The fold paths that stamp home's record at its version and the time it took: `tx/src/transact/state.rs` and
  `writer/src/speculation.rs` (`fold_global`), `tx/src/replay.rs` (`Committed::fold_global_effects`),
  `writer/src/multi/shard/exact.rs` (`fold_table_free_meta`), `writer/src/multi/shard/writer.rs`
  (`ShardWriter::apply_global`).
- `fold_meta/restore.rs` `restored_global_replica`: the replica's custody goes back to home's `(position, cap)`.

The metadata is abstracted to its stamped effects; versions of one database are naturals, times integers, effects
naturals.
-/

namespace RTDB.Multi.GlobalStamp

/-- An effect folded at a version and time: a definition's `defined_at`, a catalog change, a custody stamp. -/
structure Stamped where
  version : Nat
  time : Int
  effect : Nat
  deriving DecidableEq

structure Meta where
  headVersion : Nat
  headTime : Int
  stamped : List Stamped
  deriving DecidableEq

/-- `FoldMeta::apply`: the effect takes the head's cut. -/
def apply (m : Meta) (effect : Nat) : Meta :=
  { m with stamped := m.stamped ++ [⟨m.headVersion, m.headTime, effect⟩] }

/-- `FoldMeta::apply_global`: the effect is applied at home's cut `(version, time)`, then the shard's cut is put back. -/
def applyGlobal (m : Meta) (effect : Nat) (version : Nat) (time : Int) : Meta :=
  let stamped := apply { m with headVersion := version, headTime := time } effect
  { stamped with headVersion := m.headVersion, headTime := m.headTime }

/-- `FoldMeta::lookup_basis`: the head reads unbounded (`none`, version `u64::MAX`); any other basis reads at itself. -/
def lookupBasis (m : Meta) (b : Nat) : Option Nat :=
  if b = m.headVersion then none else some b

def readsAt (bound : Option Nat) (s : Stamped) : Bool :=
  match bound with
  | none => true
  | some b => decide (s.version ≤ b)

/-- What a positional lookup at `b` reads. -/
def visible (m : Meta) (b : Nat) : List Stamped :=
  m.stamped.filter (fun s => readsAt (lookupBasis m b) s)

/-! ## Laws -/

/-- A global record's effect is stamped at home's version and time, and the shard's cut is unchanged. -/
theorem a_global_effect_is_stamped_at_home_s_version (m : Meta) (effect version : Nat) (time : Int) :
    (applyGlobal m effect version time).stamped = m.stamped ++ [⟨version, time, effect⟩] ∧
      (applyGlobal m effect version time).headVersion = m.headVersion ∧
      (applyGlobal m effect version time).headTime = m.headTime := ⟨rfl, rfl, rfl⟩

/-- A lookup at the head reads every folded effect, global records above the shard's cut included. -/
theorem a_lookup_at_the_head_reads_every_folded_effect (m : Meta) : visible m m.headVersion = m.stamped := by
  simp [visible, lookupBasis, readsAt]

/-- A lookup at any other basis reads exactly the effects stamped at or below it. -/
theorem a_lookup_elsewhere_reads_the_effects_at_or_below_it (m : Meta) (b : Nat) (other : b ≠ m.headVersion) :
    visible m b = m.stamped.filter (fun s => decide (s.version ≤ b)) := by
  simp [visible, lookupBasis, readsAt, other]

/-- So a basis home issued judges a global record on a shard as on home: it reads the record at the head, and
elsewhere exactly when the basis is at or above home's version. -/
theorem a_basis_judges_a_global_record_by_home_s_version (m : Meta) (effect version : Nat) (time : Int) (b : Nat) :
    readsAt (lookupBasis (applyGlobal m effect version time) b) ⟨version, time, effect⟩ = true ↔
      (b = m.headVersion ∨ version ≤ b) := by
  by_cases hb : b = m.headVersion
  · simp [readsAt, lookupBasis, applyGlobal, apply, hb]
  · simp [readsAt, lookupBasis, applyGlobal, apply, hb]

/-- At N = 1 the global fold at the head's own cut is `apply`. -/
theorem at_the_head_s_cut_the_global_fold_is_apply (m : Meta) (effect : Nat) :
    applyGlobal m effect m.headVersion m.headTime = apply m effect := by
  cases m
  rfl

/-- At home and at N = 1 every stamp lies at or below the head, so the unbounded lookup at the head reads what a lookup
by the head's own version reads. -/
theorem at_home_the_head_lookup_is_the_identity (m : Meta)
    (below : ∀ s ∈ m.stamped, s.version ≤ m.headVersion) :
    visible m m.headVersion = m.stamped.filter (fun s => decide (s.version ≤ m.headVersion)) := by
  rw [a_lookup_at_the_head_reads_every_folded_effect]
  exact (List.filter_eq_self.mpr (fun s hs => by simpa using below s hs)).symm

/-! ## Controls -/

namespace Controls

def idle : Meta := { headVersion := 3, headTime := 30, stamped := [] }

/-- Mutation: `apply_global` stamps at the shard's own head (the regression). -/
def applyAtShardHead (m : Meta) (effect version : Nat) (time : Int) : Meta := apply m effect

theorem a_global_effect_stamped_at_the_shard_head_is_read_below_home_s_version :
    (visible (applyAtShardHead idle 1 7 70) 5).length = 1 ∧ visible (applyGlobal idle 1 7 70) 5 = [] := by
  decide

/-- Mutation: every basis at or above the head reads unbounded. -/
def visibleFromHeadUp (m : Meta) (b : Nat) : List Stamped :=
  m.stamped.filter (fun s => readsAt (if m.headVersion ≤ b then none else some b) s)

theorem an_exact_read_between_the_head_and_home_s_version_sees_a_later_definition :
    (visibleFromHeadUp (applyGlobal idle 1 7 70) 5).length = 1 ∧ visible (applyGlobal idle 1 7 70) 5 = [] := by
  decide

/-- Mutation: the head's lookup skips `lookup_basis` and reads at the shard's own cut. -/
def tableAtOwnCut (m : Meta) : List Stamped := m.stamped.filter (fun s => decide (s.version ≤ m.headVersion))

theorem a_head_lookup_at_its_own_cut_misses_a_definition_above_it :
    tableAtOwnCut (applyGlobal idle 1 7 70) = [] ∧
      visible (applyGlobal idle 1 7 70) (applyGlobal idle 1 7 70).headVersion = [⟨7, 70, 1⟩] := by
  decide

end Controls

end RTDB.Multi.GlobalStamp

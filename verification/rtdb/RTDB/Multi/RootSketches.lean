import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §8 ("Flush", "Root of roots"): a shard's root drops inherited-erase sketches and is cut again once overtaken.

(a) Every root a shard writes names a catalog that needs no sketch drop under the erasures the flush read: the drops
are read off the catalog with the flush's publications folded (a publication registers its table, and a registered
table's sketches go once an inherited erase names it past its last drop), and folding them clears every one
(`a_drop_clears_what_it_needs`, `a_flushed_root_needs_no_drop`).
(b) Home's `SketchesDropped` lies after its `Publish` records and before its `Beacon` and `RootPublish`, in one group
appended alone (`the_drop_precedes_the_beacon_and_the_root`, `the_group_s_count`), so a replay of home's log folds the
drop before the root and the root names the catalog the replay holds.
(c) After the roots are written the ledgers are read again, and a root overtaken under that read is cut again under it,
up to `DROP_ATTEMPTS` times, or the flush fails `rtdb/root-overtaken`: a root the loop returns is not overtaken under a
read made after it was written (`a_returned_root_is_not_overtaken_at_its_read`), so it needs no drop under that read
(`a_returned_root_needs_no_drop`); every placed shard and home is looked at, and a placeless shard, which `flush_all`
does not flush and which writes no root, is not.
(d) No publication of a shard's flush is folded after an erase of its table lands between its plan and its fold: the
shard flushes over its writer at rest and folds each publication into the head it planned it at, home's under the log to
itself; the catalog refuses the fold otherwise. Bound in the shell, not modelled.

A catalog is modelled by the tables it registers and, per table, the erase time its last sketch drop covers:
`dropThrough t` is `none` where it never dropped. The erasures map a table to the
time of the inherited erase that names it (`LineageErasures::inherited_t_e`), or of the newest erase where a row of the table
can carry a unit that no entry names (`TableCatalog::unnamed_sketches`). The one drop after a restore is Verus `sketch_drop`. Sketches unreadable by the replica are
dropped alike and not modelled apart.

Production correspondence: the link area `sketch_drop` proves `stale` and `raised` equal to the contracts of `must_drop` and
`covered_through` (`rust/crates/catalog/src/registry/sketch_drop.rs`), which `TableMeta::sketches_predate` and
`TableCatalog::with_sketches_dropped` of `registry.rs` call. `shells/root-sketches.json` binds the number of drop attempts.
-/

namespace RTDB.Multi.RootSketches

structure Catalog where
  registered : Nat → Bool
  dropThrough : Nat → Option Int

/-- A last drop through `dropped` does not cover an erase at `erase`. -/
def stale (dropped : Option Int) (erase : Int) : Bool :=
  match dropped with
  | none => true
  | some through => decide (through < erase)

/-- What the drops cover once one through `through` follows the last. -/
def raised (dropped : Option Int) (through : Int) : Int :=
  match dropped with
  | none => through
  | some last => if last < through then through else last

theorem a_raised_drop_is_not_stale (dropped : Option Int) (erase : Int) : stale (some (raised dropped erase)) erase = false := by
  cases dropped with
  | none => simp [stale, raised]
  | some last =>
    by_cases h : last < erase <;> simp [stale, raised, h]

/-- A table's sketches must go: an inherited erase names it, the catalog registers it, and its last drop does not cover
the erase. -/
abbrev needs (e : Nat → Option Int) (c : Catalog) (t : Nat) : Prop :=
  ∃ te, e t = some te ∧ c.registered t = true ∧ stale (c.dropThrough t) te = true

/-- `sketch_drops`, as a test. -/
def needsB (e : Nat → Option Int) (c : Catalog) (t : Nat) : Bool :=
  match e t with
  | none => false
  | some te => c.registered t && stale (c.dropThrough t) te

theorem needsB_iff (e : Nat → Option Int) (c : Catalog) (t : Nat) : needsB e c t = true ↔ needs e c t := by
  unfold needsB needs
  cases he : e t with
  | none => simp
  | some te => simp

/-- A drop of a table covers the erase that named it: its `through` is raised to the erase's. -/
def raiseAt (erase : Option Int) (d : Option Int) : Option Int :=
  match erase with
  | none => d
  | some te => some (raised d te)

/-- `CatalogEvent::DropSketches` of the tables `D` names. -/
def dropWith (e : Nat → Option Int) (D : Nat → Bool) (c : Catalog) : Catalog :=
  { c with dropThrough := fun t => if D t = true then raiseAt (e t) (c.dropThrough t) else c.dropThrough t }

/-- A publication registers its table. -/
def publish (p : Nat) (c : Catalog) : Catalog :=
  { c with registered := fun t => t == p || c.registered t }

/-- A flush's catalog: the drops read off `c`, the catalog with the flush's publications folded, then folded. -/
def flushDrop (e : Nat → Option Int) (c : Catalog) : Catalog := dropWith e (needsB e c) c

/-! ## (a) A root needs no drop under the erasures its flush read -/

theorem a_drop_clears_what_it_needs (e : Nat → Option Int) (c : Catalog) (D : Nat → Bool)
    (hD : ∀ t, D t = true ↔ needs e c t) (t : Nat) : ¬ needs e (dropWith e D c) t := by
  rintro ⟨te, he, hr, hle⟩
  simp only [dropWith] at hle hr
  by_cases hd : D t = true
  · rw [ite_eq_left hd, he] at hle
    simp only [raiseAt] at hle
    rw [a_raised_drop_is_not_stale] at hle
    cases hle
  · rw [ite_eq_right hd] at hle
    exact hd ((hD t).2 ⟨te, he, hr, hle⟩)

theorem a_flushed_root_needs_no_drop (e : Nat → Option Int) (c : Catalog) (t : Nat) : ¬ needs e (flushDrop e c) t :=
  a_drop_clears_what_it_needs e c (needsB e c) (fun t => needsB_iff e c t) t

/-! ## (b) Home's root group -/

inductive Item where
  | publish
  | drop
  | beacon
  | root
  deriving DecidableEq

/-- Home's root group, appended alone: its `Publish` records, the `SketchesDropped` when it drops any, the `Beacon` and
the `RootPublish`. -/
def group (n : Nat) (dropping : Bool) : List Item :=
  List.replicate n Item.publish ++ (if dropping = true then [Item.drop] else []) ++ [Item.beacon, Item.root]

theorem the_drop_precedes_the_beacon_and_the_root (n : Nat) :
    group n true = List.replicate n Item.publish ++ [Item.drop, Item.beacon, Item.root] := by
  simp [group]

/-- `count = written.records.len() + dropping + 2`. -/
theorem the_group_s_count (n : Nat) (dropping : Bool) :
    (group n dropping).length = n + (if dropping = true then 1 else 0) + 2 := by
  cases dropping <;> simp [group] <;> omega

/-! ## (c) A root overtaken after it was written is cut again -/

/-- `cut_overtaken_roots`: read the ledgers (`reads k`), return the root unless it is overtaken under that read, else
flush again under it and read again, at most `n` times. -/
def cutAgain {E C : Type} (overtaken : E → C → Bool) (reflush : E → C → C) (reads : Nat → E) :
    Nat → Nat → C → Option (C × Nat)
  | 0, _, _ => none
  | n + 1, k, root =>
    if overtaken (reads k) root = true then cutAgain overtaken reflush reads n (k + 1) (reflush (reads k) root)
    else some (root, k)

theorem a_returned_root_is_not_overtaken_at_its_read {E C : Type} (overtaken : E → C → Bool)
    (reflush : E → C → C) (reads : Nat → E) :
    ∀ (n k : Nat) (root r : C) (j : Nat), cutAgain overtaken reflush reads n k root = some (r, j) →
      overtaken (reads j) r = false ∧ k ≤ j
  | 0, k, root, r, j, h => by simp [cutAgain] at h
  | n + 1, k, root, r, j, h => by
    simp only [cutAgain] at h
    split at h
    · have later := a_returned_root_is_not_overtaken_at_its_read overtaken reflush reads n (k + 1) _ r j h
      have hj := later.2
      exact ⟨later.1, by omega⟩
    · rename_i fresh
      cases h
      exact ⟨by simpa using fresh, Nat.le_refl _⟩

/-- `roots_overtaken` over the tables a catalog may register. -/
def anyB (p : Nat → Bool) : List Nat → Bool
  | [] => false
  | t :: ts => p t || anyB p ts

theorem anyB_false (p : Nat → Bool) : ∀ (ts : List Nat), anyB p ts = false → ∀ t ∈ ts, p t = false
  | [], _, t, ht => by simp at ht
  | s :: ts, h, t, ht => by
    have h1 : p s = false := by cases hs : p s <;> simp_all [anyB]
    have h2 : anyB p ts = false := by cases hs : anyB p ts <;> simp_all [anyB]
    rcases List.mem_cons.mp ht with rfl | ht'
    · exact h1
    · exact anyB_false p ts h2 t ht'

def overtakenB (tables : List Nat) (e : Nat → Option Int) (c : Catalog) : Bool := anyB (needsB e c) tables

/-- A root the loop returns needs no drop of any table under the read the loop checked it at. -/
theorem a_returned_root_needs_no_drop (tables : List Nat) (reads : Nat → Nat → Option Int) (n k : Nat)
    (root r : Catalog) (j : Nat)
    (h : cutAgain (overtakenB tables) flushDrop reads n k root = some (r, j)) :
    k ≤ j ∧ ∀ t ∈ tables, ¬ needs (reads j) r t := by
  obtain ⟨fresh, later⟩ := a_returned_root_is_not_overtaken_at_its_read _ _ reads n k root r j h
  refine ⟨later, fun t ht hn => ?_⟩
  have := anyB_false (needsB (reads j) r) tables fresh t ht
  rw [(needsB_iff (reads j) r t).2 hn] at this
  cases this

/-! ## Controls -/

namespace Controls

def erased : Nat → Option Int := fun t => if t = 1 then some 5 else none

def noErase : Nat → Option Int := fun _ => Option.none

def blank : Catalog := ⟨fun _ => false, fun _ => Option.none⟩

/-- Mutation: home's drops read off the head before its publications fold. The publication registers table 1, which
an inherited erase at 5 names; the drops read before it miss the table, and the root keeps sketches of an erased
value. -/
theorem drops_read_before_the_publications_miss_a_registered_table :
    needsB erased (dropWith erased (needsB erased blank) (publish 1 blank)) 1 = true ∧
      needsB erased (flushDrop erased (publish 1 blank)) 1 = false := by
  decide

def groupLate (n : Nat) : List Item := List.replicate n Item.publish ++ [Item.beacon, Item.root, Item.drop]

/-- Mutation: the drop appended after the `RootPublish`. The root is no longer its group's last frame, and the catalog
it names is the one before the drop, which a replay from it folds after. -/
theorem a_drop_after_the_root_is_not_in_the_root :
    (groupLate 1).getLast? = some Item.drop ∧ (group 1 true).getLast? = some Item.root := by
  decide

/-- Mutation: no ledger read after the roots are written; the loop checks the root under the read the flush already
made. An erase of table 1 lands meanwhile: the stale loop returns the root, which then needs a drop. -/
def reads : Nat → Nat → Option Int := fun k => if k = 0 then noErase else erased

def cutStale (n : Nat) (root : Catalog) : Option (Catalog × Nat) :=
  cutAgain (fun _ c => overtakenB [1] (reads 0) c) flushDrop reads n 0 root

theorem a_root_checked_under_a_stale_read_keeps_an_overtaken_sketch :
    (match cutStale 4 (flushDrop (reads 0) (publish 1 blank)) with
      | some (r, _) => needsB (reads 1) r 1
      | Option.none => false) = true ∧
    (match cutAgain (overtakenB [1]) flushDrop reads 4 1 (flushDrop (reads 0) (publish 1 blank)) with
      | some (r, j) => needsB (reads j) r 1
      | Option.none => true) = false := by
  decide

/-- Mutation: a placeless shard looked at. `flush_all` never flushes it, so a drop it needs is never folded, and every
attempt is overtaken: the flush always fails. The placed shard's catalog is first, the placeless one second. -/
def overtakenAll (e : Nat → Option Int) (s : Catalog × Catalog) : Bool := overtakenB [1] e s.1 || overtakenB [1] e s.2

def overtakenPlaced (e : Nat → Option Int) (s : Catalog × Catalog) : Bool := overtakenB [1] e s.1

def reflushPlaced (e : Nat → Option Int) (s : Catalog × Catalog) : Catalog × Catalog := (flushDrop e s.1, s.2)

theorem looking_at_a_placeless_shard_never_clears :
    (cutAgain overtakenAll reflushPlaced (fun _ => erased) 4 0 (blank, publish 1 blank)).isSome = false ∧
      (cutAgain overtakenPlaced reflushPlaced (fun _ => erased) 4 0 (blank, publish 1 blank)).isSome = true := by
  decide

end Controls

end RTDB.Multi.RootSketches

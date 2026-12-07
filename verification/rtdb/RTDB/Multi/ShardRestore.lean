import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 V6, §8 "Restore": an idle shard records home's restore (claim-basis v2 review counterexample 2).

Every shard folding home's `Restored{position, cap}` at `at` (here `marker`) holds the restore mark
`(position, cap, at)` in its lineage, whether it restores in place or only its global replica, with the same eviction
past `MAX_RESTORES` and kept-fork names as home's `FoldMeta::restored`. So `check_not_undone(p)` refuses exactly as on
home, and the shard's next restore chains to `at`. The replica keeps its rows, files, fork caps and pins.

Production correspondence (`shells/shard-restore.json`):
- `rust/crates/fold-persisted/src/meta/fold_meta/restore.rs`: `FoldMeta::restored` (`homeRestored`, its lineage
  update `push`), `FoldMeta::restored_global_replica` (`replicaRestored`), `Restore::mark`,
  `Lineage::{undone_restore, last_restore_marker}` (`undone`, `lastMarker`), `FoldMeta::check_not_undone`.
- `rust/crates/fold-persisted/src/head.rs`: `HeadState::restored_shard` (`shardRestored`).

Fold state other than the lineage is abstracted to the head, the fork caps, the pins and the rows; positions are
versions, times integers, kept forks and their names naturals.
-/

namespace RTDB.Multi.ShardRestore

def maxRestores : Nat := 64

/-- `RestoreMark`. -/
structure Mark where
  position : Nat
  cap : Int
  marker : Nat
  deriving DecidableEq

/-- `Restore<[u8; 16]>`: `scopeCut` is the scope change's cut time, when the restore changed scope. -/
structure Restore where
  position : Nat
  cap : Int
  marker : Nat
  kept : Option Nat
  scopeCut : Option (Option Int)
  previous : Option Nat
  deriving DecidableEq

/-- `Restore::mark`: a scope change's cut time replaces the cap (`Timestamp::MIN` when it has none). -/
def Restore.mark (r : Restore) : Mark :=
  { position := r.position,
    cap := match r.scopeCut with
      | none => r.cap
      | some none => 0
      | some (some t) => t,
    marker := r.marker }

/-- `RestoreRecord`: the restore and the kept fork's `(child, name)`. -/
structure Record where
  restore : Restore
  keptName : Option (Nat × Nat)

structure Lineage where
  restores : List Restore
  evicted : Option Mark
  keptNames : Nat → Option Nat

def setName (names : Nat → Option Nat) (child name : Nat) : Nat → Option Nat :=
  fun c => if c = child then some name else names c

def dropName (names : Nat → Option Nat) (child : Nat) : Nat → Option Nat :=
  fun c => if c = child then none else names c

def evictOldest (l : Lineage) : Lineage :=
  match l.restores with
  | [] => l
  | e :: rest =>
    { restores := rest, evicted := some e.mark,
      keptNames := match e.kept with
        | some k => dropName l.keptNames k
        | none => l.keptNames }

def appended (l : Lineage) (r : Record) : Lineage := { l with restores := l.restores ++ [r.restore] }

def bounded (l : Lineage) (r : Record) : Lineage :=
  if maxRestores < (appended l r).restores.length then evictOldest (appended l r) else appended l r

/-- The lineage update both `FoldMeta::restored` and `FoldMeta::restored_global_replica` make: push the restore, evict
the oldest past `MAX_RESTORES` with its kept name, then name the kept fork. -/
def push (l : Lineage) (r : Record) : Lineage :=
  match r.keptName with
  | some (child, name) => { bounded l r with keptNames := setName (bounded l r).keptNames child name }
  | none => bounded l r

/-- The marks newest first, then the newest evicted one. -/
def marks (l : Lineage) : List Mark := l.restores.reverse.map Restore.mark ++ l.evicted.toList

/-- `Lineage::undone_restore`: the newest restore whose undone interval `(position, at)` strictly contains `p`. -/
def undone (l : Lineage) (p : Nat) : Option Mark :=
  (marks l).find? (fun m => decide (m.position < p ∧ p < m.marker))

/-- `Lineage::last_restore_marker`. -/
def lastMarker (l : Lineage) : Option Nat :=
  match l.restores.getLast? with
  | some r => some r.marker
  | none => l.evicted.map Mark.marker

/-- What a fold holds, as the restore reads it. -/
structure Fold where
  headPosition : Nat
  headTime : Int
  lineage : Lineage
  forkCaps : List (Nat × Nat × Int)
  pins : List Nat
  rows : Nat

/-- `FoldMeta::restored`'s chain check: a named predecessor is a marker below this one, and a lineage with a restore
must be named. -/
def chainBroken (l : Lineage) (r : Restore) : Bool :=
  (match r.previous with
    | some prev => prev == 0 || decide (r.marker ≤ prev)
    | none => false) ||
  (match lastMarker l with
    | some last => r.previous != some last
    | none => false)

/-- `FoldMeta::restored`: refused past the head or off the restore chain; pushes the restore and a fork cap. -/
def homeRestored (f : Fold) (r : Record) : Option Fold :=
  if r.restore.marker ≤ f.headPosition ∨ f.headPosition < r.restore.position ∨ f.headTime ≤ r.restore.cap then none
  else if chainBroken f.lineage r.restore then none
  else some { f with lineage := push f.lineage r,
    forkCaps := f.forkCaps ++ [(r.restore.marker, r.restore.position, r.restore.cap)],
    pins := match r.keptName with | some (child, _) => child :: f.pins | none => f.pins }

/-- `FoldMeta::restored_global_replica`: only the global replica goes back; the lineage records the restore. -/
def replicaRestored (f : Fold) (r : Record) : Fold := { f with lineage := push f.lineage r }

/-- `HeadState::restored_shard`. -/
def shardRestored (f : Fold) (r : Record) : Option Fold :=
  if f.headPosition = 0 ∨ f.headTime ≤ r.restore.cap then some (replicaRestored f r)
  else homeRestored f { r with restore := { r.restore with position := min r.restore.position f.headPosition } }

/-! ## Laws -/

theorem push_restores_eq (l : Lineage) (r : Record) : (push l r).restores = (bounded l r).restores := by
  unfold push
  cases h : r.keptName with
  | none => rfl
  | some kn =>
    obtain ⟨c, n⟩ := kn
    rfl

theorem bounded_restores (l : Lineage) (r : Record) : ∃ pre, (bounded l r).restores = pre ++ [r.restore] := by
  unfold bounded
  split
  · rename_i over
    cases hl : l.restores with
    | nil => simp [appended, hl, maxRestores] at over
    | cons e rest => exact ⟨rest, by simp [evictOldest, appended, hl]⟩
  · exact ⟨l.restores, rfl⟩

/-- The restore just folded is the newest in the lineage. -/
theorem the_folded_restore_is_the_newest (l : Lineage) (r : Record) :
    ∃ pre, (push l r).restores = pre ++ [r.restore] := by
  rw [push_restores_eq]
  exact bounded_restores l r

/-- A version in the folded restore's undone interval reads as undone by that restore. -/
theorem a_version_in_the_undone_interval_is_refused (l : Lineage) (r : Record) (p : Nat)
    (lower : r.restore.position < p) (upper : p < r.restore.marker) :
    undone (push l r) p = some r.restore.mark := by
  obtain ⟨pre, hpre⟩ := the_folded_restore_is_the_newest l r
  have hm : r.restore.mark.position < p ∧ p < r.restore.mark.marker := ⟨lower, upper⟩
  simp [undone, marks, hpre, List.find?, hm]

/-- The next restore chains to this one's marker. -/
theorem the_next_restore_chains_to_this_marker (l : Lineage) (r : Record) :
    lastMarker (push l r) = some r.restore.marker := by
  obtain ⟨pre, hpre⟩ := the_folded_restore_is_the_newest l r
  simp [lastMarker, hpre]

/-- On every shard as on home, the next restore naming this one's marker passes the chain check. -/
theorem the_next_restore_passes_the_chain_check (l : Lineage) (r : Record) (next : Restore)
    (names : next.previous = some r.restore.marker) (positive : 0 < r.restore.marker)
    (later : r.restore.marker < next.marker) : chainBroken (push l r) next = false := by
  have h0 : r.restore.marker ≠ 0 := by omega
  have h1 : ¬ next.marker ≤ r.restore.marker := by omega
  simp [chainBroken, the_next_restore_chains_to_this_marker l r, names, h0, h1]

/-- The lineage keeps at most `MAX_RESTORES` restores. -/
theorem the_lineage_keeps_at_most_max_restores (l : Lineage) (r : Record) (bound : l.restores.length ≤ maxRestores) :
    (push l r).restores.length ≤ maxRestores := by
  rw [push_restores_eq]
  unfold bounded
  split
  · cases hl : l.restores with
    | nil => simp [evictOldest, appended, hl, maxRestores]
    | cons e rest =>
      simp only [evictOldest, appended, hl, List.cons_append]
      rw [hl] at bound
      simp only [List.length_cons, List.length_append, List.length_singleton] at bound ⊢
      omega
  · rename_i within
    omega

/-- An idle shard's replica restore records home's restore and keeps its rows, fork caps and pins. -/
theorem a_replica_restore_records_home_s_restore_and_keeps_the_rest (f : Fold) (r : Record) :
    (replicaRestored f r).lineage = push f.lineage r ∧ (replicaRestored f r).rows = f.rows ∧
      (replicaRestored f r).forkCaps = f.forkCaps ∧ (replicaRestored f r).pins = f.pins ∧
      (replicaRestored f r).headPosition = f.headPosition := ⟨rfl, rfl, rfl, rfl, rfl⟩

/-- Every shard, restoring in place or only its replica, takes the lineage home takes. In place, versions and times
are granted in one order (SHARD-v1 V1, §5), so a shard head after the cap is at or above the restored batch and the
clamp to the shard's head keeps home's position. -/
theorem every_shard_records_home_s_restore (f f' : Fold) (r : Record)
    (ordered : r.restore.cap < f.headTime → r.restore.position ≤ f.headPosition)
    (h : shardRestored f r = some f') : f'.lineage = push f.lineage r := by
  unfold shardRestored at h
  split at h
  · cases h
    rfl
  · rename_i live
    have after : r.restore.cap < f.headTime := by
      by_cases t : f.headTime ≤ r.restore.cap
      · exact absurd (Or.inr t) live
      · omega
    have hmin : min r.restore.position f.headPosition = r.restore.position :=
      Nat.min_eq_left (ordered after)
    rw [hmin] at h
    unfold homeRestored at h
    split at h
    · cases h
    · split at h
      · cases h
      · cases h
        rfl

/-- Home and every shard that folded the same restores answer `check_not_undone` alike. -/
theorem shards_and_home_refuse_alike (home shard : Lineage) (r : Record) (same : home = shard) (p : Nat) :
    undone (push home r) p = undone (push shard r) p := by
  rw [same]

/-! ## Controls -/

namespace Controls

def restore : Restore := { position := 8, cap := 100, marker := 12, kept := none, scopeCut := none, previous := none }
def record : Record := { restore := restore, keptName := none }
def noRestores : Lineage := { restores := [], evicted := none, keptNames := fun _ => none }
def idle : Fold := { headPosition := 3, headTime := 50, lineage := noRestores, forkCaps := [], pins := [], rows := 2 }

/-- Mutation: the replica restore drops the `restores.push`. -/
def replicaWithoutPush (f : Fold) (r : Record) : Fold := f

theorem a_replica_without_the_push_reads_an_undone_version_as_live :
    undone (replicaWithoutPush idle record).lineage 10 = none ∧
      undone (replicaRestored idle record).lineage 10 = some restore.mark := by
  constructor
  · simp [replicaWithoutPush, idle, noRestores, undone, marks]
  · exact a_version_in_the_undone_interval_is_refused noRestores record 10 (by decide) (by decide)

/-- Mutation: the replica pushes the shard-clamped position instead of home's. -/
def replicaClamped (f : Fold) (r : Record) : Fold :=
  { f with lineage := push f.lineage { r with restore := { r.restore with position := min r.restore.position f.headPosition } } }

theorem a_clamped_mark_refuses_a_version_home_serves :
    (undone (replicaClamped idle record).lineage 5).isSome = true ∧
      undone (replicaRestored idle record).lineage 5 = none := by
  constructor
  · simp [replicaClamped, idle, noRestores, record, restore, undone, marks, push, bounded, appended, maxRestores,
      Restore.mark, List.find?, Nat.min_def]
  · simp [replicaRestored, idle, noRestores, record, restore, undone, marks, push, bounded, appended, maxRestores,
      Restore.mark, List.find?]

/-- Mutation: the eviction past `MAX_RESTORES` is skipped. -/
def pushWithoutEviction (l : Lineage) (r : Record) : Lineage := appended l r

def full : Lineage := { restores := List.replicate 64 restore, evicted := none, keptNames := fun _ => none }

theorem a_lineage_without_eviction_outgrows_max_restores :
    maxRestores < (pushWithoutEviction full record).restores.length ∧
      (push full record).restores.length ≤ maxRestores := by
  constructor
  · simp [pushWithoutEviction, appended, full, maxRestores]
  · exact the_lineage_keeps_at_most_max_restores full record (by simp [full, maxRestores])

end Controls

end RTDB.Multi.ShardRestore
